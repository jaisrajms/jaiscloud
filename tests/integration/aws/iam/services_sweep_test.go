package iam_test

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	awsecr "github.com/aws/aws-sdk-go-v2/service/ecr"
	awsecs "github.com/aws/aws-sdk-go-v2/service/ecs"
	awsroute53 "github.com/aws/aws-sdk-go-v2/service/route53"
	"github.com/stretchr/testify/require"
)

func TestEC2EnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	vpcOut, err := root.EC2().CreateVpc(ctx, &awsec2.CreateVpcInput{
		CidrBlock: aws.String("10.42.0.0/16"),
		TagSpecifications: []ec2types.TagSpecification{{
			ResourceType: ec2types.ResourceTypeVpc,
			Tags:         []ec2types.Tag{{Key: aws.String("env"), Value: aws.String("test")}},
		}},
	})
	require.NoError(t, err)
	vpcID := aws.ToString(vpcOut.Vpc.VpcId)
	_, allowedCreds := hardEnv.createUser(t, "ec2-describer",
		inline("describe", allowPolicy("ec2:DescribeVpcs", "*")))
	_, deniedCreds := hardEnv.createUser(t, "ec2-denied")
	_, explicitCreds := hardEnv.createUser(t, "ec2-explicit",
		inline("allow-deny", allowDenyPolicy("ec2:*", "*", "ec2:DescribeVpcs", "*")))

	describe := func(creds testCreds) error {
		_, err := hardEnv.clients(t, creds).EC2().DescribeVpcs(ctx, &awsec2.DescribeVpcsInput{VpcIds: []string{vpcID}})
		return err
	}
	require.NoError(t, describe(allowedCreds))
	requireAPIError(t, describe(deniedCreds), 403, "UnauthorizedOperation", "ec2:DescribeVpcs", "not authorized")
	requireAPIError(t, describe(explicitCreds), 403, "UnauthorizedOperation", "explicit deny", "ec2:DescribeVpcs")
}

func TestECREnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	repoOut, err := root.ECR().CreateRepository(ctx, &awsecr.CreateRepositoryInput{
		RepositoryName: aws.String("iam-repo"),
	})
	require.NoError(t, err)
	repoARN := aws.ToString(repoOut.Repository.RepositoryArn)

	_, allowedCreds := hardEnv.createUser(t, "ecr-reader",
		inline("describe", allowPolicy("ecr:DescribeRepositories", repoARN)))
	_, deniedCreds := hardEnv.createUser(t, "ecr-denied")
	_, explicitCreds := hardEnv.createUser(t, "ecr-explicit",
		inline("allow-deny", allowDenyPolicy("ecr:*", "*", "ecr:DescribeRepositories", repoARN)))

	describe := func(creds testCreds) error {
		_, err := hardEnv.clients(t, creds).ECR().DescribeRepositories(ctx, &awsecr.DescribeRepositoriesInput{
			RepositoryNames: []string{"iam-repo"},
		})
		return err
	}
	require.NoError(t, describe(allowedCreds))
	requireAPIError(t, describe(deniedCreds), 400, "AccessDeniedException", "ecr:DescribeRepositories", "not authorized")
	requireAPIError(t, describe(explicitCreds), 400, "AccessDeniedException", "explicit deny", "ecr:DescribeRepositories")
}

func TestRoute53EnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	zoneOut, err := root.Route53().CreateHostedZone(ctx, &awsroute53.CreateHostedZoneInput{
		Name: aws.String("iam.example.com"), CallerReference: aws.String("iam-accept-ref"),
	})
	require.NoError(t, err)
	zoneID := aws.ToString(zoneOut.HostedZone.Id)
	trimmed := strings.TrimPrefix(zoneID, "/hostedzone/")
	zoneARN := "arn:aws:route53:::hostedzone/" + trimmed

	_, allowedCreds := hardEnv.createUser(t, "route53-reader",
		inline("get-zone", allowPolicy("route53:GetHostedZone", zoneARN)))
	_, deniedCreds := hardEnv.createUser(t, "route53-denied")
	_, explicitCreds := hardEnv.createUser(t, "route53-explicit",
		inline("allow-deny", allowDenyPolicy("route53:*", "*", "route53:GetHostedZone", zoneARN)))

	get := func(creds testCreds) error {
		_, err := hardEnv.clients(t, creds).Route53().GetHostedZone(ctx, &awsroute53.GetHostedZoneInput{Id: aws.String("/hostedzone/" + trimmed)})
		return err
	}
	require.NoError(t, get(allowedCreds))
	requireAPIError(t, get(deniedCreds), 403, "AccessDenied", "route53:GetHostedZone", "not authorized")
	requireAPIError(t, get(explicitCreds), 403, "AccessDenied", "explicit deny", "route53:GetHostedZone")
}

func TestECSEnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	_, err := root.ECS().CreateCluster(ctx, &awsecs.CreateClusterInput{ClusterName: aws.String("iam-cluster")})
	require.NoError(t, err)

	_, allowedCreds := hardEnv.createUser(t, "ecs-lister",
		inline("list", allowPolicy("ecs:ListClusters", "*")))
	_, deniedCreds := hardEnv.createUser(t, "ecs-denied")
	_, explicitCreds := hardEnv.createUser(t, "ecs-explicit",
		inline("allow-deny", allowDenyPolicy("ecs:*", "*", "ecs:ListClusters", "*")))

	list := func(creds testCreds) error {
		_, err := hardEnv.clients(t, creds).ECS().ListClusters(ctx, &awsecs.ListClustersInput{})
		return err
	}
	require.NoError(t, list(allowedCreds))
	requireAPIError(t, list(deniedCreds), 400, "AccessDeniedException", "ecs:ListClusters", "not authorized")
	requireAPIError(t, list(explicitCreds), 400, "AccessDeniedException", "explicit deny", "ecs:ListClusters")
}
