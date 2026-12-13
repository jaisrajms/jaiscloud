package compute_test

import (
	"context"
	"fmt"
	"testing"

	"jaiscloud/internal/aws/provider/compute"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func computeNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "ec2",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			return fmt.Sprintf("arn:aws:ec2:us-east-1:000000000000:%s/%s", resourceType, name)
		},
	}
}

func callCompute(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["Compute."+action](context.Background(), computeNR(params))
	require.NoError(t, err)
	return resp.Data
}

func callComputeErr(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) *model.ProviderError {
	t.Helper()
	_, err := routes["Compute."+action](context.Background(), computeNR(params))
	require.Error(t, err)
	pe, ok := err.(*model.ProviderError)
	require.True(t, ok, "expected ProviderError, got %T", err)
	return pe
}

func TestSecurityGroupDefaultEgressAndRevoke(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()

	out := callCompute(t, routes, "CreateSecurityGroup", map[string]any{
		"GroupName":        "web",
		"GroupDescription": "web",
		"VpcId":            "vpc-dflt00000000",
	})
	sgID := fmt.Sprint(out["GroupId"])
	require.NotEmpty(t, sgID)

	desc := callCompute(t, routes, "DescribeSecurityGroups", map[string]any{"Filter.1.Name": "group-id", "Filter.1.Value.1": sgID})
	groups := desc["SecurityGroups"].([]map[string]any)
	require.Len(t, groups, 1)
	egress := groups[0]["EgressRules"].([]map[string]any)
	require.Len(t, egress, 1)
	assert.Equal(t, "-1", egress[0]["IpProtocol"])
	ranges := egress[0]["IpRanges"].([]map[string]any)
	require.Len(t, ranges, 1)
	assert.Equal(t, "0.0.0.0/0", ranges[0]["CidrIp"])

	callCompute(t, routes, "RevokeSecurityGroupEgress", map[string]any{
		"GroupId":                           sgID,
		"IpPermissions.1.IpProtocol":        "-1",
		"IpPermissions.1.IpRanges.1.CidrIp": "0.0.0.0/0",
	})
	desc = callCompute(t, routes, "DescribeSecurityGroups", map[string]any{"Filter.1.Name": "group-id", "Filter.1.Value.1": sgID})
	assert.Empty(t, desc["SecurityGroups"].([]map[string]any)[0]["EgressRules"].([]map[string]any))

	pe := callComputeErr(t, routes, "RevokeSecurityGroupEgress", map[string]any{
		"GroupId":                           sgID,
		"IpPermissions.1.IpProtocol":        "-1",
		"IpPermissions.1.IpRanges.1.CidrIp": "0.0.0.0/0",
	})
	assert.Equal(t, "InvalidPermission.NotFound", pe.Code)
}

func TestSecurityGroupRuleCRUD(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()

	out := callCompute(t, routes, "CreateSecurityGroup", map[string]any{
		"GroupName":        "rules",
		"GroupDescription": "rules",
		"VpcId":            "vpc-dflt00000000",
	})
	sgID := fmt.Sprint(out["GroupId"])

	auth := callCompute(t, routes, "AuthorizeSecurityGroupIngress", map[string]any{
		"GroupId":                                sgID,
		"IpPermissions.1.IpProtocol":             "tcp",
		"IpPermissions.1.FromPort":               "443",
		"IpPermissions.1.ToPort":                 "443",
		"IpPermissions.1.IpRanges.1.CidrIp":      "10.0.0.0/8",
		"IpPermissions.1.IpRanges.1.Description": "web",
		"TagSpecification.1.Tag.1.Key":           "env",
		"TagSpecification.1.Tag.1.Value":         "prod",
	})
	created := auth["SecurityGroupRules"].([]map[string]any)
	require.Len(t, created, 1)
	ruleID := fmt.Sprint(created[0]["SecurityGroupRuleId"])
	require.NotEmpty(t, ruleID)

	rules := callCompute(t, routes, "DescribeSecurityGroupRules", map[string]any{"SecurityGroupRuleId.1": ruleID})
	list := rules["SecurityGroupRules"].([]map[string]any)
	require.Len(t, list, 1)
	assert.Equal(t, ruleID, list[0]["SecurityGroupRuleId"])
	assert.Equal(t, "10.0.0.0/8", list[0]["CidrIpv4"])
	assert.Equal(t, "web", list[0]["Description"])
	assert.Equal(t, "prod", list[0]["Tags"].(map[string]string)["env"])
	assert.Equal(t, false, list[0]["IsEgress"])

	callCompute(t, routes, "ModifySecurityGroupRules", map[string]any{
		"GroupId": sgID,
		"SecurityGroupRule.1.SecurityGroupRuleId":           ruleID,
		"SecurityGroupRule.1.SecurityGroupRule.Description": "updated",
	})
	rules = callCompute(t, routes, "DescribeSecurityGroupRules", map[string]any{"SecurityGroupRuleId.1": ruleID})
	assert.Equal(t, "updated", rules["SecurityGroupRules"].([]map[string]any)[0]["Description"])

	callCompute(t, routes, "RevokeSecurityGroupIngress", map[string]any{
		"GroupId":               sgID,
		"SecurityGroupRuleId.1": ruleID,
	})
	rules = callCompute(t, routes, "DescribeSecurityGroupRules", map[string]any{"SecurityGroupRuleId.1": ruleID})
	assert.Empty(t, rules["SecurityGroupRules"].([]map[string]any))

	pe := callComputeErr(t, routes, "RevokeSecurityGroupIngress", map[string]any{
		"GroupId":               sgID,
		"SecurityGroupRuleId.1": ruleID,
	})
	assert.Equal(t, "InvalidPermission.NotFound", pe.Code)
}
