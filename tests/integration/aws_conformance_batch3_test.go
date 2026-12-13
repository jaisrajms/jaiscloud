package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsathena "github.com/aws/aws-sdk-go-v2/service/athena"
	athenatypes "github.com/aws/aws-sdk-go-v2/service/athena/types"
	"github.com/aws/aws-sdk-go-v2/service/backup"
	awscwl "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	kinesistypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	awsrds "github.com/aws/aws-sdk-go-v2/service/rds"
	rdstypes "github.com/aws/aws-sdk-go-v2/service/rds/types"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatch3_EC2SecurityGroupRules(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newEC2Client(t)

	vpc, err := client.CreateVpc(ctx, &awsec2.CreateVpcInput{CidrBlock: aws.String("10.77.0.0/16")})
	require.NoError(t, err)
	sg, err := client.CreateSecurityGroup(ctx, &awsec2.CreateSecurityGroupInput{
		GroupName:   aws.String("batch3-sg"),
		Description: aws.String("batch3"),
		VpcId:       vpc.Vpc.VpcId,
	})
	require.NoError(t, err)

	desc, err := client.DescribeSecurityGroups(ctx, &awsec2.DescribeSecurityGroupsInput{GroupIds: []string{aws.ToString(sg.GroupId)}})
	require.NoError(t, err)
	require.Len(t, desc.SecurityGroups, 1)
	require.Len(t, desc.SecurityGroups[0].IpPermissionsEgress, 1)
	assert.Equal(t, "-1", aws.ToString(desc.SecurityGroups[0].IpPermissionsEgress[0].IpProtocol))
	require.Len(t, desc.SecurityGroups[0].IpPermissionsEgress[0].IpRanges, 1)
	assert.Equal(t, "0.0.0.0/0", aws.ToString(desc.SecurityGroups[0].IpPermissionsEgress[0].IpRanges[0].CidrIp))

	_, err = client.RevokeSecurityGroupEgress(ctx, &awsec2.RevokeSecurityGroupEgressInput{
		GroupId: sg.GroupId,
		IpPermissions: []ec2types.IpPermission{{
			IpProtocol: aws.String("-1"),
			IpRanges:   []ec2types.IpRange{{CidrIp: aws.String("0.0.0.0/0")}},
		}},
	})
	require.NoError(t, err)
	_, err = client.RevokeSecurityGroupEgress(ctx, &awsec2.RevokeSecurityGroupEgressInput{
		GroupId: sg.GroupId,
		IpPermissions: []ec2types.IpPermission{{
			IpProtocol: aws.String("-1"),
			IpRanges:   []ec2types.IpRange{{CidrIp: aws.String("0.0.0.0/0")}},
		}},
	})
	assertAWSError(t, err, "InvalidPermission.NotFound")

	auth, err := client.AuthorizeSecurityGroupIngress(ctx, &awsec2.AuthorizeSecurityGroupIngressInput{
		GroupId: sg.GroupId,
		IpPermissions: []ec2types.IpPermission{{
			IpProtocol: aws.String("tcp"),
			FromPort:   aws.Int32(443),
			ToPort:     aws.Int32(443),
			IpRanges:   []ec2types.IpRange{{CidrIp: aws.String("10.0.0.0/8"), Description: aws.String("web")}},
		}},
		TagSpecifications: []ec2types.TagSpecification{{
			ResourceType: ec2types.ResourceTypeSecurityGroupRule,
			Tags:         []ec2types.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
		}},
	})
	require.NoError(t, err)
	require.Len(t, auth.SecurityGroupRules, 1)
	ruleID := aws.ToString(auth.SecurityGroupRules[0].SecurityGroupRuleId)
	require.NotEmpty(t, ruleID)

	rules, err := client.DescribeSecurityGroupRules(ctx, &awsec2.DescribeSecurityGroupRulesInput{
		SecurityGroupRuleIds: []string{ruleID},
	})
	require.NoError(t, err)
	require.Len(t, rules.SecurityGroupRules, 1)
	rule := rules.SecurityGroupRules[0]
	assert.Equal(t, aws.ToString(sg.GroupId), aws.ToString(rule.GroupId))
	assert.False(t, aws.ToBool(rule.IsEgress))
	assert.Equal(t, "10.0.0.0/8", aws.ToString(rule.CidrIpv4))
	assert.Equal(t, "web", aws.ToString(rule.Description))
	require.Len(t, rule.Tags, 1)
	assert.Equal(t, "env", aws.ToString(rule.Tags[0].Key))

	_, err = client.ModifySecurityGroupRules(ctx, &awsec2.ModifySecurityGroupRulesInput{
		GroupId: sg.GroupId,
		SecurityGroupRules: []ec2types.SecurityGroupRuleUpdate{{
			SecurityGroupRuleId: aws.String(ruleID),
			SecurityGroupRule:   &ec2types.SecurityGroupRuleRequest{Description: aws.String("updated")},
		}},
	})
	require.NoError(t, err)
	rules, err = client.DescribeSecurityGroupRules(ctx, &awsec2.DescribeSecurityGroupRulesInput{SecurityGroupRuleIds: []string{ruleID}})
	require.NoError(t, err)
	assert.Equal(t, "updated", aws.ToString(rules.SecurityGroupRules[0].Description))

	_, err = client.RevokeSecurityGroupIngress(ctx, &awsec2.RevokeSecurityGroupIngressInput{
		GroupId:              sg.GroupId,
		SecurityGroupRuleIds: []string{ruleID},
	})
	require.NoError(t, err)
	rules, err = client.DescribeSecurityGroupRules(ctx, &awsec2.DescribeSecurityGroupRulesInput{SecurityGroupRuleIds: []string{ruleID}})
	require.NoError(t, err)
	assert.Empty(t, rules.SecurityGroupRules)
}

func TestBatch3_IAMPermissionsBoundary(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newIAMClient(t)
	assume := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	policyDoc := `{"Version":"2012-10-17","Statement":[]}`
	boundaryPolicy, err := client.CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("batch3-boundary"),
		PolicyDocument: aws.String(policyDoc),
	})
	require.NoError(t, err)
	nextPolicy, err := client.CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("batch3-boundary-next"),
		PolicyDocument: aws.String(policyDoc),
	})
	require.NoError(t, err)
	userPolicy, err := client.CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("batch3-user-boundary"),
		PolicyDocument: aws.String(policyDoc),
	})
	require.NoError(t, err)
	userNextPolicy, err := client.CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("batch3-user-boundary-next"),
		PolicyDocument: aws.String(policyDoc),
	})
	require.NoError(t, err)

	created, err := client.CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName:                 aws.String("batch3-role"),
		AssumeRolePolicyDocument: aws.String(assume),
		PermissionsBoundary:      boundaryPolicy.Policy.Arn,
		Tags:                     []iamtypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
	require.NotNil(t, created.Role.PermissionsBoundary)
	assert.Equal(t, aws.ToString(boundaryPolicy.Policy.Arn), aws.ToString(created.Role.PermissionsBoundary.PermissionsBoundaryArn))

	got, err := client.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String("batch3-role")})
	require.NoError(t, err)
	require.NotNil(t, got.Role.PermissionsBoundary)
	assert.Equal(t, iamtypes.PermissionsBoundaryAttachmentTypePolicy, got.Role.PermissionsBoundary.PermissionsBoundaryType)

	_, err = client.PutRolePermissionsBoundary(ctx, &awsiam.PutRolePermissionsBoundaryInput{
		RoleName:            aws.String("batch3-role"),
		PermissionsBoundary: nextPolicy.Policy.Arn,
	})
	require.NoError(t, err)
	got, err = client.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String("batch3-role")})
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(nextPolicy.Policy.Arn), aws.ToString(got.Role.PermissionsBoundary.PermissionsBoundaryArn))

	_, err = client.DeleteRolePermissionsBoundary(ctx, &awsiam.DeleteRolePermissionsBoundaryInput{RoleName: aws.String("batch3-role")})
	require.NoError(t, err)
	got, err = client.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String("batch3-role")})
	require.NoError(t, err)
	assert.Nil(t, got.Role.PermissionsBoundary)

	_, err = client.PutRolePermissionsBoundary(ctx, &awsiam.PutRolePermissionsBoundaryInput{
		RoleName:            aws.String("batch3-role"),
		PermissionsBoundary: aws.String("arn:aws:iam::000000000000:policy/does-not-exist"),
	})
	assertAWSError(t, err, "NoSuchEntity")

	user, err := client.CreateUser(ctx, &awsiam.CreateUserInput{
		UserName:            aws.String("batch3-user"),
		PermissionsBoundary: userPolicy.Policy.Arn,
	})
	require.NoError(t, err)
	require.NotNil(t, user.User.PermissionsBoundary)
	_, err = client.PutUserPermissionsBoundary(ctx, &awsiam.PutUserPermissionsBoundaryInput{
		UserName:            aws.String("batch3-user"),
		PermissionsBoundary: userNextPolicy.Policy.Arn,
	})
	require.NoError(t, err)
	gotUser, err := client.GetUser(ctx, &awsiam.GetUserInput{UserName: aws.String("batch3-user")})
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(userNextPolicy.Policy.Arn), aws.ToString(gotUser.User.PermissionsBoundary.PermissionsBoundaryArn))
	_, err = client.DeleteUserPermissionsBoundary(ctx, &awsiam.DeleteUserPermissionsBoundaryInput{UserName: aws.String("batch3-user")})
	require.NoError(t, err)
}

func TestBatch3_RDSTagsAndSnapshotReadback(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newRDSClient(t)

	subnet, err := client.CreateDBSubnetGroup(ctx, &awsrds.CreateDBSubnetGroupInput{
		DBSubnetGroupName:        aws.String("batch3-subnets"),
		DBSubnetGroupDescription: aws.String("batch3"),
		SubnetIds:                []string{"subnet-dflt000000000001"},
		Tags:                     []rdstypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
	tags, err := client.ListTagsForResource(ctx, &awsrds.ListTagsForResourceInput{ResourceName: subnet.DBSubnetGroup.DBSubnetGroupArn})
	require.NoError(t, err)
	require.Len(t, tags.TagList, 1)
	assert.Equal(t, "env", aws.ToString(tags.TagList[0].Key))

	_, err = client.CreateDBInstance(ctx, &awsrds.CreateDBInstanceInput{
		DBInstanceIdentifier: aws.String("batch3-db"),
		DBInstanceClass:      aws.String("db.t3.micro"),
		Engine:               aws.String("postgres"),
		MasterUsername:       aws.String("admin"),
		MasterUserPassword:   aws.String("password123"),
		DBSubnetGroupName:    subnet.DBSubnetGroup.DBSubnetGroupName,
	})
	require.NoError(t, err)
	snap, err := client.CreateDBSnapshot(ctx, &awsrds.CreateDBSnapshotInput{
		DBSnapshotIdentifier: aws.String("batch3-snap"),
		DBInstanceIdentifier: aws.String("batch3-db"),
		Tags:                 []rdstypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
	snapARN := aws.ToString(snap.DBSnapshot.DBSnapshotArn)
	require.NotEmpty(t, snapARN)

	snaps, err := client.DescribeDBSnapshots(ctx, &awsrds.DescribeDBSnapshotsInput{DBSnapshotIdentifier: aws.String("batch3-snap")})
	require.NoError(t, err)
	require.Len(t, snaps.DBSnapshots, 1)
	assert.Equal(t, snapARN, aws.ToString(snaps.DBSnapshots[0].DBSnapshotArn))

	attrs, err := client.DescribeDBSnapshotAttributes(ctx, &awsrds.DescribeDBSnapshotAttributesInput{DBSnapshotIdentifier: aws.String("batch3-snap")})
	require.NoError(t, err)
	require.NotNil(t, attrs.DBSnapshotAttributesResult)
	require.Len(t, attrs.DBSnapshotAttributesResult.DBSnapshotAttributes, 1)
	assert.Equal(t, "restore", aws.ToString(attrs.DBSnapshotAttributesResult.DBSnapshotAttributes[0].AttributeName))

	tags, err = client.ListTagsForResource(ctx, &awsrds.ListTagsForResourceInput{ResourceName: aws.String(snapARN)})
	require.NoError(t, err)
	require.Len(t, tags.TagList, 1)

	_, err = client.DeleteDBSnapshot(ctx, &awsrds.DeleteDBSnapshotInput{DBSnapshotIdentifier: aws.String("batch3-snap")})
	require.NoError(t, err)
	_, err = client.ListTagsForResource(ctx, &awsrds.ListTagsForResourceInput{ResourceName: aws.String(snapARN)})
	assertAWSError(t, err, "ResourceNotFoundFault")
}

func TestBatch3_RDSOptionGroupTags(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newRDSClient(t)

	created, err := client.CreateOptionGroup(ctx, &awsrds.CreateOptionGroupInput{
		OptionGroupName:        aws.String("batch3-og"),
		OptionGroupDescription: aws.String("batch3"),
		EngineName:             aws.String("postgres"),
		MajorEngineVersion:     aws.String("15"),
		Tags:                   []rdstypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
	arn := aws.ToString(created.OptionGroup.OptionGroupArn)
	tags, err := client.ListTagsForResource(ctx, &awsrds.ListTagsForResourceInput{ResourceName: aws.String(arn)})
	require.NoError(t, err)
	require.Len(t, tags.TagList, 1)

	_, err = client.AddTagsToResource(ctx, &awsrds.AddTagsToResourceInput{
		ResourceName: aws.String(arn),
		Tags:         []rdstypes.Tag{{Key: aws.String("team"), Value: aws.String("db")}},
	})
	require.NoError(t, err)
	tags, err = client.ListTagsForResource(ctx, &awsrds.ListTagsForResourceInput{ResourceName: aws.String(arn)})
	require.NoError(t, err)
	assert.Len(t, tags.TagList, 2)

	_, err = client.RemoveTagsFromResource(ctx, &awsrds.RemoveTagsFromResourceInput{
		ResourceName: aws.String(arn),
		TagKeys:      []string{"team"},
	})
	require.NoError(t, err)
	tags, err = client.ListTagsForResource(ctx, &awsrds.ListTagsForResourceInput{ResourceName: aws.String(arn)})
	require.NoError(t, err)
	assert.Len(t, tags.TagList, 1)
}

func TestBatch3_RDSParameterApplyType(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newRDSClient(t)

	_, err := client.CreateDBParameterGroup(ctx, &awsrds.CreateDBParameterGroupInput{
		DBParameterGroupName:   aws.String("batch3-pg"),
		DBParameterGroupFamily: aws.String("postgres15"),
		Description:            aws.String("batch3"),
	})
	require.NoError(t, err)
	_, err = client.ModifyDBParameterGroup(ctx, &awsrds.ModifyDBParameterGroupInput{
		DBParameterGroupName: aws.String("batch3-pg"),
		Parameters: []rdstypes.Parameter{
			{ParameterName: aws.String("shared_buffers"), ParameterValue: aws.String("1024"), ApplyMethod: rdstypes.ApplyMethodPendingReboot},
			{ParameterName: aws.String("work_mem"), ParameterValue: aws.String("4MB"), ApplyMethod: rdstypes.ApplyMethodImmediate},
		},
	})
	require.NoError(t, err)
	out, err := client.DescribeDBParameters(ctx, &awsrds.DescribeDBParametersInput{DBParameterGroupName: aws.String("batch3-pg")})
	require.NoError(t, err)
	byName := map[string]rdstypes.Parameter{}
	for _, p := range out.Parameters {
		byName[aws.ToString(p.ParameterName)] = p
	}
	assert.Equal(t, "static", aws.ToString(byName["shared_buffers"].ApplyType))
	assert.Equal(t, rdstypes.ApplyMethodPendingReboot, byName["shared_buffers"].ApplyMethod)
	assert.Equal(t, "dynamic", aws.ToString(byName["work_mem"].ApplyType))
	assert.Equal(t, rdstypes.ApplyMethodImmediate, byName["work_mem"].ApplyMethod)
}

func TestBatch3_VpcEndpointServicesAndCRUD(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newEC2ClientInRegion(t, "us-west-2")

	services, err := client.DescribeVpcEndpointServices(ctx, &awsec2.DescribeVpcEndpointServicesInput{
		ServiceNames: []string{"com.amazonaws.us-west-2.kinesis-streams"},
	})
	require.NoError(t, err)
	require.Len(t, services.ServiceDetails, 1)
	detail := services.ServiceDetails[0]
	assert.Equal(t, "com.amazonaws.us-west-2.kinesis-streams", aws.ToString(detail.ServiceName))
	require.Len(t, detail.ServiceType, 1)
	assert.Equal(t, ec2types.ServiceTypeInterface, detail.ServiceType[0].ServiceType)
	assert.Equal(t, "kinesis.us-west-2.amazonaws.com", aws.ToString(detail.PrivateDnsName))
	assert.NotEmpty(t, detail.AvailabilityZones)

	_, err = client.DescribeVpcEndpointServices(ctx, &awsec2.DescribeVpcEndpointServicesInput{
		ServiceNames: []string{"com.amazonaws.us-west-2.not-a-service"},
	})
	assertAWSError(t, err, "InvalidServiceName")

	vpcs, err := client.DescribeVpcs(ctx, &awsec2.DescribeVpcsInput{})
	require.NoError(t, err)
	require.NotEmpty(t, vpcs.Vpcs)
	var vpcID string
	for _, vpc := range vpcs.Vpcs {
		if aws.ToBool(vpc.IsDefault) {
			vpcID = aws.ToString(vpc.VpcId)
		}
	}
	require.NotEmpty(t, vpcID)
	subnets, err := client.DescribeSubnets(ctx, &awsec2.DescribeSubnetsInput{})
	require.NoError(t, err)
	require.NotEmpty(t, subnets.Subnets)
	subnetID := aws.ToString(subnets.Subnets[0].SubnetId)
	groups, err := client.DescribeSecurityGroups(ctx, &awsec2.DescribeSecurityGroupsInput{
		Filters: []ec2types.Filter{{Name: aws.String("group-name"), Values: []string{"default"}}},
	})
	require.NoError(t, err)
	require.NotEmpty(t, groups.SecurityGroups)
	sgID := aws.ToString(groups.SecurityGroups[0].GroupId)

	created, err := client.CreateVpcEndpoint(ctx, &awsec2.CreateVpcEndpointInput{
		VpcId:             aws.String(vpcID),
		ServiceName:       aws.String("com.amazonaws.us-west-2.kinesis-streams"),
		VpcEndpointType:   ec2types.VpcEndpointTypeInterface,
		SubnetIds:         []string{subnetID},
		SecurityGroupIds:  []string{sgID},
		PrivateDnsEnabled: aws.Bool(true),
		PolicyDocument:    aws.String(`{"Version":"2012-10-17","Statement":[]}`),
		TagSpecifications: []ec2types.TagSpecification{{
			ResourceType: ec2types.ResourceTypeVpcEndpoint,
			Tags:         []ec2types.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
		}},
	})
	require.NoError(t, err)
	require.NotNil(t, created.VpcEndpoint)
	epID := aws.ToString(created.VpcEndpoint.VpcEndpointId)
	require.NotEmpty(t, epID)

	described, err := client.DescribeVpcEndpoints(ctx, &awsec2.DescribeVpcEndpointsInput{VpcEndpointIds: []string{epID}})
	require.NoError(t, err)
	require.Len(t, described.VpcEndpoints, 1)
	ep := described.VpcEndpoints[0]
	assert.Equal(t, epID, aws.ToString(ep.VpcEndpointId))
	assert.Equal(t, vpcID, aws.ToString(ep.VpcId))
	assert.Equal(t, "com.amazonaws.us-west-2.kinesis-streams", aws.ToString(ep.ServiceName))
	assert.True(t, aws.ToBool(ep.PrivateDnsEnabled))
	assert.Equal(t, []string{subnetID}, ep.SubnetIds)
	require.Len(t, ep.Groups, 1)
	assert.Equal(t, sgID, aws.ToString(ep.Groups[0].GroupId))
	assert.NotEmpty(t, ep.PolicyDocument)
	require.NotEmpty(t, ep.DnsEntries)
	assert.Equal(t, "Z1D633PJN98FT9", aws.ToString(ep.DnsEntries[0].HostedZoneId))
	assert.NotEmpty(t, ep.NetworkInterfaceIds)
	require.Len(t, ep.Tags, 1)

	_, err = client.ModifyVpcEndpoint(ctx, &awsec2.ModifyVpcEndpointInput{
		VpcEndpointId:  aws.String(epID),
		PolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"*","Resource":"*"}]}`),
	})
	require.NoError(t, err)
	described, err = client.DescribeVpcEndpoints(ctx, &awsec2.DescribeVpcEndpointsInput{VpcEndpointIds: []string{epID}})
	require.NoError(t, err)
	assert.Contains(t, aws.ToString(described.VpcEndpoints[0].PolicyDocument), `"Effect":"Allow"`)

	deleted, err := client.DeleteVpcEndpoints(ctx, &awsec2.DeleteVpcEndpointsInput{VpcEndpointIds: []string{epID}})
	require.NoError(t, err)
	assert.Empty(t, deleted.Unsuccessful)
	described, err = client.DescribeVpcEndpoints(ctx, &awsec2.DescribeVpcEndpointsInput{VpcEndpointIds: []string{epID}})
	require.NoError(t, err)
	assert.Empty(t, described.VpcEndpoints)
}

func TestBatch3_KinesisDescribeLimits(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newKinesisClient(t)

	initial, err := client.DescribeLimits(ctx, &kinesis.DescribeLimitsInput{})
	require.NoError(t, err)
	assert.Equal(t, int32(500), aws.ToInt32(initial.ShardLimit))
	assert.Equal(t, int32(50), aws.ToInt32(initial.OnDemandStreamCountLimit))
	assert.Equal(t, int32(0), aws.ToInt32(initial.OpenShardCount))

	_, err = client.CreateStream(ctx, &kinesis.CreateStreamInput{StreamName: aws.String("batch3-provisioned"), ShardCount: aws.Int32(3)})
	require.NoError(t, err)
	_, err = client.CreateStream(ctx, &kinesis.CreateStreamInput{
		StreamName:        aws.String("batch3-ondemand"),
		StreamModeDetails: &kinesistypes.StreamModeDetails{StreamMode: kinesistypes.StreamModeOnDemand},
	})
	require.NoError(t, err)

	limits, err := client.DescribeLimits(ctx, &kinesis.DescribeLimitsInput{})
	require.NoError(t, err)
	assert.Equal(t, int32(4), aws.ToInt32(limits.OpenShardCount))
	assert.Equal(t, int32(1), aws.ToInt32(limits.OnDemandStreamCount))

	_, err = client.DeleteStream(ctx, &kinesis.DeleteStreamInput{StreamName: aws.String("batch3-provisioned")})
	require.NoError(t, err)
	_, err = client.DeleteStream(ctx, &kinesis.DeleteStreamInput{StreamName: aws.String("batch3-ondemand")})
	require.NoError(t, err)
	limits, err = client.DescribeLimits(ctx, &kinesis.DescribeLimitsInput{})
	require.NoError(t, err)
	assert.Equal(t, int32(0), aws.ToInt32(limits.OpenShardCount))
	assert.Equal(t, int32(0), aws.ToInt32(limits.OnDemandStreamCount))
}

func TestBatch3_CLI(t *testing.T) {
	if _, err := exec.LookPath("aws"); err != nil {
		t.Skip("aws CLI not installed")
	}
	resetState(t)
	run := func(args ...string) []byte {
		t.Helper()
		args = append([]string{"--endpoint-url", jaiscloudEndpoint}, args...)
		cmd := exec.Command("aws", args...)
		cmd.Env = append(os.Environ(),
			"AWS_ACCESS_KEY_ID=test",
			"AWS_SECRET_ACCESS_KEY=test",
			"AWS_DEFAULT_REGION=us-east-1",
			"AWS_PAGER=",
		)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "aws %v: %s", args, string(out))
		return out
	}

	var services struct {
		ServiceDetails []struct {
			ServiceName string `json:"ServiceName"`
			PrivateDNS  string `json:"PrivateDnsName"`
		} `json:"ServiceDetails"`
	}
	require.NoError(t, json.Unmarshal(run("ec2", "describe-vpc-endpoint-services",
		"--service-names", "com.amazonaws.us-east-1.kinesis-streams", "--output", "json"), &services))
	require.Len(t, services.ServiceDetails, 1)
	assert.Equal(t, "com.amazonaws.us-east-1.kinesis-streams", services.ServiceDetails[0].ServiceName)
	assert.Equal(t, "kinesis.us-east-1.amazonaws.com", services.ServiceDetails[0].PrivateDNS)

	var limits struct {
		ShardLimit          int32 `json:"ShardLimit"`
		OpenShardCount      int32 `json:"OpenShardCount"`
		OnDemandStreamCount int32 `json:"OnDemandStreamCount"`
		OnDemandLimit       int32 `json:"OnDemandStreamCountLimit"`
	}
	require.NoError(t, json.Unmarshal(run("kinesis", "describe-limits", "--output", "json"), &limits))
	assert.Equal(t, int32(500), limits.ShardLimit)
	assert.Equal(t, int32(50), limits.OnDemandLimit)
}

func TestBatch3_EC2EbsDefaults(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newEC2Client(t)

	out, err := client.GetEbsDefaultKmsKeyId(ctx, &awsec2.GetEbsDefaultKmsKeyIdInput{})
	require.NoError(t, err)
	assert.Equal(t, "alias/aws/ebs", aws.ToString(out.KmsKeyId))

	enc, err := client.GetEbsEncryptionByDefault(ctx, &awsec2.GetEbsEncryptionByDefaultInput{})
	require.NoError(t, err)
	assert.False(t, aws.ToBool(enc.EbsEncryptionByDefault))

	_, err = client.ModifyEbsDefaultKmsKeyId(ctx, &awsec2.ModifyEbsDefaultKmsKeyIdInput{KmsKeyId: aws.String("alias/custom")})
	require.NoError(t, err)
	out, err = client.GetEbsDefaultKmsKeyId(ctx, &awsec2.GetEbsDefaultKmsKeyIdInput{})
	require.NoError(t, err)
	assert.Equal(t, "alias/custom", aws.ToString(out.KmsKeyId))

	enabled, err := client.EnableEbsEncryptionByDefault(ctx, &awsec2.EnableEbsEncryptionByDefaultInput{})
	require.NoError(t, err)
	assert.True(t, aws.ToBool(enabled.EbsEncryptionByDefault))
	enc, err = client.GetEbsEncryptionByDefault(ctx, &awsec2.GetEbsEncryptionByDefaultInput{})
	require.NoError(t, err)
	assert.True(t, aws.ToBool(enc.EbsEncryptionByDefault))

	disabled, err := client.DisableEbsEncryptionByDefault(ctx, &awsec2.DisableEbsEncryptionByDefaultInput{})
	require.NoError(t, err)
	assert.False(t, aws.ToBool(disabled.EbsEncryptionByDefault))

	reset, err := client.ResetEbsDefaultKmsKeyId(ctx, &awsec2.ResetEbsDefaultKmsKeyIdInput{})
	require.NoError(t, err)
	assert.Equal(t, "alias/aws/ebs", aws.ToString(reset.KmsKeyId))
}

func TestBatch3_SNSSubscriptionAttributes(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	topic, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("batch3-topic")})
	require.NoError(t, err)
	sub, err := client.Subscribe(ctx, &awssns.SubscribeInput{
		TopicArn: topic.TopicArn,
		Protocol: aws.String("sqs"),
		Endpoint: aws.String("arn:aws:sqs:us-east-1:000000000000:batch3-queue"),
	})
	require.NoError(t, err)
	attrs, err := client.GetSubscriptionAttributes(ctx, &awssns.GetSubscriptionAttributesInput{SubscriptionArn: sub.SubscriptionArn})
	require.NoError(t, err)
	assert.Equal(t, "false", attrs.Attributes["PendingConfirmation"])
	assert.Equal(t, "true", attrs.Attributes["ConfirmationWasAuthenticated"])
	assert.Equal(t, "false", attrs.Attributes["RawMessageDelivery"])
	assert.NotEmpty(t, attrs.Attributes["EffectiveDeliveryPolicy"])

	_, err = client.SetSubscriptionAttributes(ctx, &awssns.SetSubscriptionAttributesInput{
		SubscriptionArn: sub.SubscriptionArn,
		AttributeName:   aws.String("RawMessageDelivery"),
		AttributeValue:  aws.String("true"),
	})
	require.NoError(t, err)
	_, err = client.SetSubscriptionAttributes(ctx, &awssns.SetSubscriptionAttributesInput{
		SubscriptionArn: sub.SubscriptionArn,
		AttributeName:   aws.String("FilterPolicy"),
		AttributeValue:  aws.String(`{"env":["prod"]}`),
	})
	require.NoError(t, err)
	attrs, err = client.GetSubscriptionAttributes(ctx, &awssns.GetSubscriptionAttributesInput{SubscriptionArn: sub.SubscriptionArn})
	require.NoError(t, err)
	assert.Equal(t, "true", attrs.Attributes["RawMessageDelivery"])
	assert.JSONEq(t, `{"env":["prod"]}`, attrs.Attributes["FilterPolicy"])
	assert.Equal(t, "MessageAttributes", attrs.Attributes["FilterPolicyScope"])
}

func TestBatch3_CloudWatchLogsTags(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newCWLClient(t)

	_, err := client.CreateLogGroup(ctx, &awscwl.CreateLogGroupInput{
		LogGroupName: aws.String("batch3-lg"),
		Tags:         map[string]string{"env": "prod"},
	})
	require.NoError(t, err)
	arn := "arn:aws:logs:us-east-1:000000000000:log-group:batch3-lg"
	for _, resource := range []string{arn, arn + ":*"} {
		tags, err := client.ListTagsForResource(ctx, &awscwl.ListTagsForResourceInput{ResourceArn: aws.String(resource)})
		require.NoError(t, err, resource)
		assert.Equal(t, "prod", tags.Tags["env"], resource)
	}

	_, err = client.TagResource(ctx, &awscwl.TagResourceInput{
		ResourceArn: aws.String(arn + ":*"),
		Tags:        map[string]string{"team": "db"},
	})
	require.NoError(t, err)
	tags, err := client.ListTagsForResource(ctx, &awscwl.ListTagsForResourceInput{ResourceArn: aws.String(arn)})
	require.NoError(t, err)
	assert.Equal(t, "db", tags.Tags["team"])
}

func TestBatch3_AthenaWorkGroupsAndQueries(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newAthenaClient(t)

	_, err := client.CreateWorkGroup(ctx, &awsathena.CreateWorkGroupInput{
		Name: aws.String("batch3-wg"),
		Configuration: &athenatypes.WorkGroupConfiguration{
			ResultConfiguration:             &athenatypes.ResultConfiguration{OutputLocation: aws.String("s3://bucket/out")},
			EnforceWorkGroupConfiguration:   aws.Bool(true),
			PublishCloudWatchMetricsEnabled: aws.Bool(true),
			BytesScannedCutoffPerQuery:      aws.Int64(10000000),
			EngineVersion:                   &athenatypes.EngineVersion{SelectedEngineVersion: aws.String("AUTO")},
		},
		Tags: []athenatypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)

	wg, err := client.GetWorkGroup(ctx, &awsathena.GetWorkGroupInput{WorkGroup: aws.String("batch3-wg")})
	require.NoError(t, err)
	require.NotNil(t, wg.WorkGroup.Configuration)
	assert.Equal(t, "s3://bucket/out", aws.ToString(wg.WorkGroup.Configuration.ResultConfiguration.OutputLocation))
	assert.True(t, aws.ToBool(wg.WorkGroup.Configuration.EnforceWorkGroupConfiguration))
	assert.Equal(t, int64(10000000), aws.ToInt64(wg.WorkGroup.Configuration.BytesScannedCutoffPerQuery))

	tags, err := client.ListTagsForResource(ctx, &awsathena.ListTagsForResourceInput{
		ResourceARN: aws.String("arn:aws:athena:us-east-1:000000000000:workgroup/batch3-wg"),
	})
	require.NoError(t, err)
	require.Len(t, tags.Tags, 1)

	started, err := client.StartQueryExecution(ctx, &awsathena.StartQueryExecutionInput{
		QueryString: aws.String("select 1"),
		WorkGroup:   aws.String("batch3-wg"),
	})
	require.NoError(t, err)
	exec, err := client.GetQueryExecution(ctx, &awsathena.GetQueryExecutionInput{QueryExecutionId: started.QueryExecutionId})
	require.NoError(t, err)
	assert.Equal(t, athenatypes.QueryExecutionStateSucceeded, exec.QueryExecution.Status.State)
	results, err := client.GetQueryResults(ctx, &awsathena.GetQueryResultsInput{QueryExecutionId: started.QueryExecutionId})
	require.NoError(t, err)
	require.NotNil(t, results.ResultSet)

	groups, err := client.ListWorkGroups(ctx, &awsathena.ListWorkGroupsInput{})
	require.NoError(t, err)
	assert.NotEmpty(t, groups.WorkGroups)
}

func rssCall(t *testing.T, action string, payload any) map[string]any {
	t.Helper()
	body, _ := json.Marshal(payload)
	req, err := http.NewRequest(http.MethodPost, jaiscloudEndpoint+"/", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", "RedshiftServerless."+action)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(data))
	var out map[string]any
	require.NoError(t, json.Unmarshal(data, &out))
	return out
}

func TestBatch3_RedshiftServerless(t *testing.T) {
	resetState(t)

	nsOut := rssCall(t, "CreateNamespace", map[string]any{
		"namespaceName":     "batch3-ns",
		"adminUsername":     "admin",
		"dbName":            "dev",
		"kmsKeyId":          "alias/aws/redshift",
		"iamRoles":          []string{"arn:aws:iam::000000000000:role/rss"},
		"logExports":        []string{"userlog"},
		"defaultIamRoleArn": "arn:aws:iam::000000000000:role/rss",
		"tags":              []map[string]string{{"key": "env", "value": "prod"}},
	})
	ns := nsOut["namespace"].(map[string]any)
	assert.Equal(t, "admin", ns["adminUsername"])
	assert.Equal(t, "dev", ns["dbName"])
	assert.NotEmpty(t, ns["namespaceArn"])

	wgOut := rssCall(t, "CreateWorkgroup", map[string]any{
		"workgroupName":      "batch3-wg",
		"namespaceName":      "batch3-ns",
		"baseCapacity":       32,
		"publiclyAccessible": true,
	})
	wg := wgOut["workgroup"].(map[string]any)
	assert.Equal(t, "batch3-ns", wg["namespaceName"])
	assert.NotEmpty(t, wg["workgroupArn"])

	got := rssCall(t, "GetNamespace", map[string]any{"namespaceName": "batch3-ns"})
	assert.Equal(t, "batch3-ns", got["namespace"].(map[string]any)["namespaceName"])
	namespaces := rssCall(t, "ListNamespaces", map[string]any{})
	assert.NotEmpty(t, namespaces["namespaces"])
	workgroups := rssCall(t, "ListWorkgroups", map[string]any{})
	assert.NotEmpty(t, workgroups["workgroups"])

	arn := ns["namespaceArn"].(string)
	tags := rssCall(t, "ListTagsForResource", map[string]any{"resourceArn": arn})
	require.Len(t, tags["tags"], 1)
	rssCall(t, "TagResource", map[string]any{"resourceArn": arn, "tags": []map[string]string{{"key": "team", "value": "db"}}})
	tags = rssCall(t, "ListTagsForResource", map[string]any{"resourceArn": arn})
	assert.Len(t, tags["tags"], 2)
	rssCall(t, "UntagResource", map[string]any{"resourceArn": arn, "tagKeys": []string{"team"}})
	tags = rssCall(t, "ListTagsForResource", map[string]any{"resourceArn": arn})
	assert.Len(t, tags["tags"], 1)

	rssCall(t, "DeleteWorkgroup", map[string]any{"workgroupName": "batch3-wg"})
	rssCall(t, "DeleteNamespace", map[string]any{"namespaceName": "batch3-ns"})
	namespaces = rssCall(t, "ListNamespaces", map[string]any{})
	assert.Empty(t, namespaces["namespaces"])
}

func TestBatch3_BackupSettings(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newBackupClient(t)

	region, err := client.DescribeRegionSettings(ctx, &backup.DescribeRegionSettingsInput{})
	require.NoError(t, err)
	require.NotEmpty(t, region.ResourceTypeOptInPreference)

	_, err = client.UpdateRegionSettings(ctx, &backup.UpdateRegionSettingsInput{
		ResourceTypeOptInPreference: map[string]bool{"S3": false},
	})
	require.NoError(t, err)
	region, err = client.DescribeRegionSettings(ctx, &backup.DescribeRegionSettingsInput{})
	require.NoError(t, err)
	assert.False(t, region.ResourceTypeOptInPreference["S3"])

	global, err := client.DescribeGlobalSettings(ctx, &backup.DescribeGlobalSettingsInput{})
	require.NoError(t, err)
	assert.Equal(t, "false", global.GlobalSettings["isCrossAccountBackupEnabled"])

	_, err = client.UpdateGlobalSettings(ctx, &backup.UpdateGlobalSettingsInput{
		GlobalSettings: map[string]string{"isCrossAccountBackupEnabled": "true"},
	})
	require.NoError(t, err)
	global, err = client.DescribeGlobalSettings(ctx, &backup.DescribeGlobalSettingsInput{})
	require.NoError(t, err)
	assert.Equal(t, "true", global.GlobalSettings["isCrossAccountBackupEnabled"])
}
