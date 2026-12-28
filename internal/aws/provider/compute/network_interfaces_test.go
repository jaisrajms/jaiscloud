package compute_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"testing"

	"jaiscloud/internal/aws/provider/compute"
	"jaiscloud/internal/aws/provider/lambda"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func seedNetworkInterface(t *testing.T, res store.ResourceStore, data map[string]any) {
	t.Helper()
	raw, err := json.Marshal(data)
	require.NoError(t, err)
	require.NoError(t, res.Create(context.Background(), "000000000000", "us-east-1", store.ResourceEntry{
		Type: "ec2_network_interface",
		ID:   fmt.Sprint(data["NetworkInterfaceId"]),
		Data: raw,
	}))
}

func describeInterfaceIDs(t *testing.T, routes map[string]provider.HandlerFunc, params map[string]any) []string {
	t.Helper()
	out := callCompute(t, routes, "DescribeNetworkInterfaces", params)
	enis := out["NetworkInterfaces"].([]map[string]any)
	ids := make([]string, 0, len(enis))
	for _, eni := range enis {
		ids = append(ids, fmt.Sprint(eni["NetworkInterfaceId"]))
	}
	return ids
}

func TestDeleteDetachedLambdaENIAndSecurityGroupCleanup(t *testing.T) {
	res := store.NewMemoryResourceStore()
	p := compute.New(res, "000000000000", "us-east-1")
	routes := p.Routes()

	sg := callCompute(t, routes, "CreateSecurityGroup", map[string]any{
		"GroupName":        "retired-eks-sg",
		"GroupDescription": "retired",
		"VpcId":            "vpc-dflt00000000",
	})
	sgID := fmt.Sprint(sg["GroupId"])

	const eniID = "eni-0123456789abcdef0"
	seedNetworkInterface(t, res, map[string]any{
		"NetworkInterfaceId": eniID,
		"VpcId":              "vpc-dflt00000000",
		"SubnetId":           "subnet-dflt000000000001",
		"Status":             "available",
		"Description":        "AWS Lambda VPC ENI (detached)",
		"InterfaceType":      "lambda",
		"SecurityGroupIds":   []string{sgID},
		"ManagedBy":          "lambda",
		"OwnerId":            "000000000000",
	})

	// The detached ENI is visible, including its security-group association.
	desc := callCompute(t, routes, "DescribeNetworkInterfaces", map[string]any{
		"Filter.1.Name":    "group-id",
		"Filter.1.Value.1": sgID,
		"Filter.2.Name":    "status",
		"Filter.2.Value.1": "available",
	})
	enis := desc["NetworkInterfaces"].([]map[string]any)
	require.Len(t, enis, 1)
	assert.Equal(t, eniID, enis[0]["NetworkInterfaceId"])
	groups := enis[0]["Groups"].([]map[string]any)
	require.Len(t, groups, 1)
	assert.Equal(t, sgID, groups[0]["GroupId"])

	// While the ENI references the group, SG deletion is a dependency violation.
	pe := callComputeErr(t, routes, "DeleteSecurityGroup", map[string]any{"GroupId": sgID})
	assert.Equal(t, "DependencyViolation", pe.Code)

	callCompute(t, routes, "DeleteNetworkInterface", map[string]any{"NetworkInterfaceId": eniID})

	assert.NotContains(t, describeInterfaceIDs(t, routes, map[string]any{}), eniID,
		"deleted ENI must disappear from DescribeNetworkInterfaces")

	// With the ENI gone, the retired security group can be deleted.
	callCompute(t, routes, "DeleteSecurityGroup", map[string]any{"GroupId": sgID})
	groupsOut := callCompute(t, routes, "DescribeSecurityGroups", map[string]any{"GroupId.1": sgID})
	assert.Empty(t, groupsOut["SecurityGroups"].([]map[string]any))
}

func TestDeleteNetworkInterfaceRejectsInUseAndAttached(t *testing.T) {
	res := store.NewMemoryResourceStore()
	p := compute.New(res, "000000000000", "us-east-1")
	routes := p.Routes()

	const inUseID = "eni-11111111111111111"
	const attachedID = "eni-22222222222222222"
	seedNetworkInterface(t, res, map[string]any{
		"NetworkInterfaceId": inUseID,
		"VpcId":              "vpc-dflt00000000",
		"SubnetId":           "subnet-dflt000000000001",
		"Status":             "in-use",
		"Attachment": map[string]any{
			"AttachmentId": "eni-attach-11111111",
			"Status":       "attached",
		},
	})
	seedNetworkInterface(t, res, map[string]any{
		"NetworkInterfaceId": attachedID,
		"VpcId":              "vpc-dflt00000000",
		"SubnetId":           "subnet-dflt000000000001",
		"Status":             "available",
		"Attachment": map[string]any{
			"AttachmentId": "eni-attach-22222222",
			"InstanceId":   "i-0123456789abcdef0",
			"Status":       "attached",
		},
	})

	for _, id := range []string{inUseID, attachedID} {
		pe := callComputeErr(t, routes, "DeleteNetworkInterface", map[string]any{"NetworkInterfaceId": id})
		assert.Equal(t, "InvalidParameterValue", pe.Code)
		assert.Contains(t, pe.Message, "currently in use")
	}
	assert.ElementsMatch(t, []string{inUseID, attachedID}, describeInterfaceIDs(t, routes, map[string]any{}))
}

func TestDeleteNetworkInterfaceMissingAndMalformedIDs(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()

	pe := callComputeErr(t, routes, "DeleteNetworkInterface", map[string]any{})
	assert.Equal(t, "MissingParameter", pe.Code)

	pe = callComputeErr(t, routes, "DeleteNetworkInterface", map[string]any{"NetworkInterfaceId": "not-an-eni"})
	assert.Equal(t, "InvalidNetworkInterfaceID.Malformed", pe.Code)

	pe = callComputeErr(t, routes, "DeleteNetworkInterface", map[string]any{"NetworkInterfaceId": "eni-xyz"})
	assert.Equal(t, "InvalidNetworkInterfaceID.Malformed", pe.Code)

	pe = callComputeErr(t, routes, "DeleteNetworkInterface", map[string]any{"NetworkInterfaceId": "eni-12345678"})
	assert.Equal(t, "InvalidNetworkInterfaceID.NotFound", pe.Code)
}

func TestDeleteNetworkInterfaceDryRunDoesNotMutate(t *testing.T) {
	res := store.NewMemoryResourceStore()
	p := compute.New(res, "000000000000", "us-east-1")
	routes := p.Routes()

	const eniID = "eni-abcdef01234567890"
	seedNetworkInterface(t, res, map[string]any{
		"NetworkInterfaceId": eniID,
		"VpcId":              "vpc-dflt00000000",
		"SubnetId":           "subnet-dflt000000000001",
		"Status":             "available",
	})

	pe := callComputeErr(t, routes, "DeleteNetworkInterface", map[string]any{
		"DryRun":             "true",
		"NetworkInterfaceId": eniID,
	})
	assert.Equal(t, "DryRunOperation", pe.Code)
	assert.Contains(t, describeInterfaceIDs(t, routes, map[string]any{}), eniID,
		"dry-run delete must not remove the interface")

	callCompute(t, routes, "DeleteNetworkInterface", map[string]any{
		"DryRun":             "false",
		"NetworkInterfaceId": eniID,
	})
	assert.NotContains(t, describeInterfaceIDs(t, routes, map[string]any{}), eniID)
}

func TestLambdaVPCCreatesInUseENIsAndDetachesOnDelete(t *testing.T) {
	res := store.NewMemoryResourceStore()
	ctx := context.Background()
	routes := compute.New(res, "000000000000", "us-east-1").Routes()

	vpc := callCompute(t, routes, "CreateVpc", map[string]any{"CidrBlock": "10.42.0.0/16"})
	vpcID := fmt.Sprint(vpc["Vpc"].(map[string]any)["VpcId"])
	subnet := callCompute(t, routes, "CreateSubnet", map[string]any{
		"VpcId": vpcID, "CidrBlock": "10.42.1.0/24", "AvailabilityZone": "us-east-1a",
	})
	subnetID := fmt.Sprint(subnet["Subnet"].(map[string]any)["SubnetId"])
	sg := callCompute(t, routes, "CreateSecurityGroup", map[string]any{
		"GroupName": "lambda-sg", "GroupDescription": "lambda", "VpcId": vpcID,
	})
	sgID := fmt.Sprint(sg["GroupId"])

	lp := lambda.New(res)
	lambdaRID := func(resourceType, name string) string {
		return fmt.Sprintf("arn:aws:lambda:us-east-1:000000000000:%s:%s", resourceType, name)
	}
	createNR := &model.NormalizedRequest{
		Service: "lambda", AccountID: "000000000000", Region: "us-east-1",
		ResourceID: lambdaRID,
		Params: map[string]any{
			"FunctionName": "legacy-eni-fn",
			"Runtime":      "provided",
			"Role":         "arn:aws:iam::000000000000:role/lambda-role",
			"Handler":      "index.handler",
			"Code": map[string]any{
				"ZipFile": base64.StdEncoding.EncodeToString([]byte("zip")),
			},
			"VpcConfig": map[string]any{
				"SubnetIds":        []any{subnetID},
				"SecurityGroupIds": []any{sgID},
			},
		},
	}
	_, err := lp.CreateFunction(ctx, createNR)
	require.NoError(t, err)

	// Active workload ENI is in-use and cannot be deleted.
	desc := callCompute(t, routes, "DescribeNetworkInterfaces", map[string]any{
		"Filter.1.Name":    "group-id",
		"Filter.1.Value.1": sgID,
	})
	enis := desc["NetworkInterfaces"].([]map[string]any)
	require.Len(t, enis, 1)
	activeID := fmt.Sprint(enis[0]["NetworkInterfaceId"])
	assert.Equal(t, "in-use", enis[0]["Status"])
	pe := callComputeErr(t, routes, "DeleteNetworkInterface", map[string]any{"NetworkInterfaceId": activeID})
	assert.Equal(t, "InvalidParameterValue", pe.Code)

	// Deleting the function leaves a detached legacy ENI that cleanup can remove.
	_, err = lp.DeleteFunction(ctx, &model.NormalizedRequest{
		Service: "lambda", AccountID: "000000000000", Region: "us-east-1",
		ResourceID: lambdaRID,
		Params:     map[string]any{"_function_name": "legacy-eni-fn"},
	})
	require.NoError(t, err)
	desc = callCompute(t, routes, "DescribeNetworkInterfaces", map[string]any{
		"Filter.1.Name":    "group-id",
		"Filter.1.Value.1": sgID,
	})
	enis = desc["NetworkInterfaces"].([]map[string]any)
	require.Len(t, enis, 1)
	assert.Equal(t, "available", enis[0]["Status"])
	callCompute(t, routes, "DeleteNetworkInterface", map[string]any{"NetworkInterfaceId": activeID})
	callCompute(t, routes, "DeleteSecurityGroup", map[string]any{"GroupId": sgID})
}
