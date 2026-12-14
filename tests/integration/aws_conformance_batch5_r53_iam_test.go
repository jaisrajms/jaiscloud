package integration_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	awsroute53 "github.com/aws/aws-sdk-go-v2/service/route53"
	r53types "github.com/aws/aws-sdk-go-v2/service/route53/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatch5_Route53HostedZoneAssociations(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newRoute53Client(t)

	// Route53 validates VPC references against EC2, so the VPCs must exist.
	ec2c := newEC2Client(t)
	createVPCWithID(t, ec2c, "vpc-batch5")
	createVPCWithID(t, ec2c, "vpc-batch5-b")

	public, err := client.CreateHostedZone(ctx, &awsroute53.CreateHostedZoneInput{
		Name:            aws.String("public.example.com"),
		CallerReference: aws.String("batch5-public"),
		HostedZoneConfig: &r53types.HostedZoneConfig{
			Comment: aws.String("public zone"),
		},
	})
	require.NoError(t, err)
	require.NotNil(t, public.HostedZone)
	assert.Equal(t, "public zone", aws.ToString(public.HostedZone.Config.Comment))
	assert.Equal(t, int64(2), aws.ToInt64(public.HostedZone.ResourceRecordSetCount))
	require.NotNil(t, public.DelegationSet)
	require.Len(t, public.DelegationSet.NameServers, 4)
	_, err = client.GetHostedZone(ctx, &awsroute53.GetHostedZoneInput{Id: public.HostedZone.Id})
	require.NoError(t, err)

	private, err := client.CreateHostedZone(ctx, &awsroute53.CreateHostedZoneInput{
		Name:            aws.String("private.example.com"),
		CallerReference: aws.String("batch5-private"),
		HostedZoneConfig: &r53types.HostedZoneConfig{
			PrivateZone: true,
		},
		VPC: &r53types.VPC{
			VPCId:     aws.String("vpc-batch5"),
			VPCRegion: r53types.VPCRegion("us-east-1"),
		},
	})
	require.NoError(t, err)
	require.NotNil(t, private.VPC)
	assert.Equal(t, "vpc-batch5", aws.ToString(private.VPC.VPCId))

	got, err := client.GetHostedZone(ctx, &awsroute53.GetHostedZoneInput{Id: private.HostedZone.Id})
	require.NoError(t, err)
	require.Len(t, got.VPCs, 1)
	assert.Equal(t, "vpc-batch5", aws.ToString(got.VPCs[0].VPCId))

	byVPC, err := client.ListHostedZonesByVPC(ctx, &awsroute53.ListHostedZonesByVPCInput{
		VPCId:     aws.String("vpc-batch5"),
		VPCRegion: r53types.VPCRegion("us-east-1"),
	})
	require.NoError(t, err)
	require.Len(t, byVPC.HostedZoneSummaries, 1)
	assert.Equal(t, "private.example.com.", aws.ToString(byVPC.HostedZoneSummaries[0].Name))

	_, err = client.AssociateVPCWithHostedZone(ctx, &awsroute53.AssociateVPCWithHostedZoneInput{
		HostedZoneId: private.HostedZone.Id,
		VPC: &r53types.VPC{
			VPCId:     aws.String("vpc-batch5-b"),
			VPCRegion: r53types.VPCRegion("us-east-1"),
		},
	})
	require.NoError(t, err)
	got, err = client.GetHostedZone(ctx, &awsroute53.GetHostedZoneInput{Id: private.HostedZone.Id})
	require.NoError(t, err)
	require.Len(t, got.VPCs, 2)

	_, err = client.DisassociateVPCFromHostedZone(ctx, &awsroute53.DisassociateVPCFromHostedZoneInput{
		HostedZoneId: private.HostedZone.Id,
		VPC: &r53types.VPC{
			VPCId:     aws.String("vpc-batch5"),
			VPCRegion: r53types.VPCRegion("us-east-1"),
		},
	})
	require.NoError(t, err)
	got, err = client.GetHostedZone(ctx, &awsroute53.GetHostedZoneInput{Id: private.HostedZone.Id})
	require.NoError(t, err)
	require.Len(t, got.VPCs, 1)
	assert.Equal(t, "vpc-batch5-b", aws.ToString(got.VPCs[0].VPCId))

	_, err = client.ChangeTagsForResource(ctx, &awsroute53.ChangeTagsForResourceInput{
		ResourceType: r53types.TagResourceTypeHostedzone,
		ResourceId:   public.HostedZone.Id,
		AddTags:      []r53types.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
	tags, err := client.ListTagsForResource(ctx, &awsroute53.ListTagsForResourceInput{
		ResourceType: r53types.TagResourceTypeHostedzone,
		ResourceId:   public.HostedZone.Id,
	})
	require.NoError(t, err)
	require.Len(t, tags.ResourceTagSet.Tags, 1)
	assert.Equal(t, "env", aws.ToString(tags.ResourceTagSet.Tags[0].Key))

	updated, err := client.UpdateHostedZoneComment(ctx, &awsroute53.UpdateHostedZoneCommentInput{
		Id:      public.HostedZone.Id,
		Comment: aws.String("updated comment"),
	})
	require.NoError(t, err)
	assert.Equal(t, "updated comment", aws.ToString(updated.HostedZone.Config.Comment))
}

func TestBatch5_IAMDescriptions(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newIAMClient(t)

	policy, err := client.CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("batch5-described"),
		PolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[]}`),
		Description:    aws.String("batch5 policy description"),
	})
	require.NoError(t, err)
	assert.Equal(t, "batch5 policy description", aws.ToString(policy.Policy.Description))

	gotPolicy, err := client.GetPolicy(ctx, &awsiam.GetPolicyInput{PolicyArn: policy.Policy.Arn})
	require.NoError(t, err)
	assert.Equal(t, "batch5 policy description", aws.ToString(gotPolicy.Policy.Description))

	policies, err := client.ListPolicies(ctx, &awsiam.ListPoliciesInput{Scope: iamtypes.PolicyScopeTypeLocal})
	require.NoError(t, err)
	require.NotEmpty(t, policies.Policies)
	assert.Equal(t, "batch5 policy description", aws.ToString(policies.Policies[0].Description))

	role, err := client.CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName:                 aws.String("batch5-role"),
		AssumeRolePolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[]}`),
		Description:              aws.String("initial role description"),
	})
	require.NoError(t, err)
	assert.Equal(t, "initial role description", aws.ToString(role.Role.Description))

	updated, err := client.UpdateRoleDescription(ctx, &awsiam.UpdateRoleDescriptionInput{
		RoleName:    aws.String("batch5-role"),
		Description: aws.String("updated role description"),
	})
	require.NoError(t, err)
	assert.Equal(t, "updated role description", aws.ToString(updated.Role.Description))

	_, err = client.UpdateRole(ctx, &awsiam.UpdateRoleInput{
		RoleName:           aws.String("batch5-role"),
		Description:        aws.String("second update"),
		MaxSessionDuration: aws.Int32(7200),
	})
	require.NoError(t, err)
	read, err := client.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String("batch5-role")})
	require.NoError(t, err)
	assert.Equal(t, "second update", aws.ToString(read.Role.Description))
	assert.Equal(t, int32(7200), aws.ToInt32(read.Role.MaxSessionDuration))

	_, err = client.CreateUser(ctx, &awsiam.CreateUserInput{UserName: aws.String("batch5-user")})
	require.NoError(t, err)
	_, err = client.AttachRolePolicy(ctx, &awsiam.AttachRolePolicyInput{
		RoleName: aws.String("batch5-role"), PolicyArn: policy.Policy.Arn,
	})
	require.NoError(t, err)
	_, err = client.AttachUserPolicy(ctx, &awsiam.AttachUserPolicyInput{
		UserName: aws.String("batch5-user"), PolicyArn: policy.Policy.Arn,
	})
	require.NoError(t, err)

	entities, err := client.ListEntitiesForPolicy(ctx, &awsiam.ListEntitiesForPolicyInput{
		PolicyArn: policy.Policy.Arn,
	})
	require.NoError(t, err)
	require.Len(t, entities.PolicyRoles, 1)
	require.Len(t, entities.PolicyUsers, 1)
	assert.Equal(t, "batch5-role", aws.ToString(entities.PolicyRoles[0].RoleName))
	assert.Equal(t, "batch5-user", aws.ToString(entities.PolicyUsers[0].UserName))
}
