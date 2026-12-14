package compute_test

import (
	"fmt"
	"testing"

	"jaiscloud/internal/aws/provider/compute"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func createGroup(t *testing.T, routes map[string]provider.HandlerFunc, name string) string {
	t.Helper()
	out := callCompute(t, routes, "CreateSecurityGroup", map[string]any{
		"GroupName":        name,
		"GroupDescription": name,
		"VpcId":            "vpc-reftest",
	})
	return fmt.Sprint(out["GroupId"])
}

// createTestVPC creates a VPC with a caller-chosen ID so security-group tests
// can reference a VPC that exists (AWS rejects a group in an unknown VPC).
func createTestVPC(t *testing.T, routes map[string]provider.HandlerFunc, vpcID string) {
	t.Helper()
	callCompute(t, routes, "CreateVpc", map[string]any{
		"CidrBlock":                      "10.0.0.0/16",
		"TagSpecification.1.Tag.1.Key":   "_custom_id_",
		"TagSpecification.1.Tag.1.Value": vpcID,
	})
}

// TestSecurityGroupRuleGroupReferences pins the wire form the AWS CLI and SDK
// send: UserIdGroupPairs is serialized as IpPermissions.N.Groups.M.GroupId.
// The rule must keep the referenced group in both authorize and describe
// responses, survive description edits, and block deletion of the group it
// points at.
func TestSecurityGroupRuleGroupReferences(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()
	createTestVPC(t, routes, "vpc-reftest")
	a := createGroup(t, routes, "a")
	b := createGroup(t, routes, "b")

	auth := callCompute(t, routes, "AuthorizeSecurityGroupIngress", map[string]any{
		"GroupId":                          b,
		"IpPermissions.1.IpProtocol":       "tcp",
		"IpPermissions.1.FromPort":         "9443",
		"IpPermissions.1.ToPort":           "9443",
		"IpPermissions.1.Groups.1.GroupId": a,
	})
	rules := auth["SecurityGroupRules"].([]map[string]any)
	require.Len(t, rules, 1)
	ruleID := fmt.Sprint(rules[0]["SecurityGroupRuleId"])
	info, _ := rules[0]["ReferencedGroupInfo"].(map[string]any)
	require.NotNil(t, info, "authorize response lost ReferencedGroupInfo")
	assert.Equal(t, a, info["GroupId"])
	assert.Equal(t, "000000000000", info["UserId"])

	// DescribeSecurityGroups returns the pair.
	desc := callCompute(t, routes, "DescribeSecurityGroups", map[string]any{"GroupId.1": b})
	groups := desc["SecurityGroups"].([]map[string]any)
	require.Len(t, groups, 1)
	perms := groups[0]["IngressRules"].([]map[string]any)
	require.Len(t, perms, 1)
	pairs := perms[0]["UserIdGroupPairs"].([]map[string]any)
	require.Len(t, pairs, 1, "UserIdGroupPairs was empty")
	assert.Equal(t, a, pairs[0]["GroupId"])
	assert.Equal(t, "000000000000", pairs[0]["UserId"])

	// DescribeSecurityGroupRules returns ReferencedGroupInfo.
	list := callCompute(t, routes, "DescribeSecurityGroupRules", map[string]any{"SecurityGroupRuleId.1": ruleID})
	listed := list["SecurityGroupRules"].([]map[string]any)
	require.Len(t, listed, 1)
	listedInfo, _ := listed[0]["ReferencedGroupInfo"].(map[string]any)
	require.NotNil(t, listedInfo)
	assert.Equal(t, a, listedInfo["GroupId"])

	// Description edits must keep the reference.
	callCompute(t, routes, "ModifySecurityGroupRules", map[string]any{
		"GroupId": b,
		"SecurityGroupRule.1.SecurityGroupRuleId":           ruleID,
		"SecurityGroupRule.1.SecurityGroupRule.Description": "updated",
	})
	callCompute(t, routes, "UpdateSecurityGroupRuleDescriptionsIngress", map[string]any{
		"GroupId": b,
		"SecurityGroupRuleDescription.1.SecurityGroupRuleId": ruleID,
		"SecurityGroupRuleDescription.1.Description":         "updated again",
	})
	list = callCompute(t, routes, "DescribeSecurityGroupRules", map[string]any{"SecurityGroupRuleId.1": ruleID})
	listedInfo, _ = list["SecurityGroupRules"].([]map[string]any)[0]["ReferencedGroupInfo"].(map[string]any)
	require.NotNil(t, listedInfo, "description update dropped ReferencedGroupInfo")
	assert.Equal(t, a, listedInfo["GroupId"])
	assert.Equal(t, "updated again", list["SecurityGroupRules"].([]map[string]any)[0]["Description"])

	// Deleting the referenced group is a DependencyViolation until the rule is
	// revoked (using the Groups wire form again).
	pe := callComputeErr(t, routes, "DeleteSecurityGroup", map[string]any{"GroupId": a})
	assert.Equal(t, "DependencyViolation", pe.Code)

	callCompute(t, routes, "RevokeSecurityGroupIngress", map[string]any{
		"GroupId":                          b,
		"IpPermissions.1.IpProtocol":       "tcp",
		"IpPermissions.1.FromPort":         "9443",
		"IpPermissions.1.ToPort":           "9443",
		"IpPermissions.1.Groups.1.GroupId": a,
	})
	callCompute(t, routes, "DeleteSecurityGroup", map[string]any{"GroupId": a})

	// Egress references use the same wire form.
	auth = callCompute(t, routes, "AuthorizeSecurityGroupEgress", map[string]any{
		"GroupId":                          b,
		"IpPermissions.1.IpProtocol":       "tcp",
		"IpPermissions.1.FromPort":         "8443",
		"IpPermissions.1.ToPort":           "8443",
		"IpPermissions.1.Groups.1.GroupId": b,
	})
	egress := auth["SecurityGroupRules"].([]map[string]any)
	require.Len(t, egress, 1)
	egressInfo, _ := egress[0]["ReferencedGroupInfo"].(map[string]any)
	require.NotNil(t, egressInfo)
	assert.Equal(t, b, egressInfo["GroupId"])
	assert.True(t, egress[0]["IsEgress"].(bool))
}
