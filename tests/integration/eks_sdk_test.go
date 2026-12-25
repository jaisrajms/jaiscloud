package integration_test

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awseks "github.com/aws/aws-sdk-go-v2/service/eks"
	ekstypes "github.com/aws/aws-sdk-go-v2/service/eks/types"
	smithy "github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newEKSClient(t *testing.T) *awseks.Client {
	t.Helper()
	cfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
	)
	require.NoError(t, err)
	return awseks.NewFromConfig(cfg, func(o *awseks.Options) {
		o.BaseEndpoint = aws.String(jaiscloudEndpoint)
	})
}

// TestEKSSDKRoundTrip exercises the EKS wire format through the AWS SDK for Go
// v2, which decodes typed timestamps as epoch-second JSON numbers and maps
// not-found responses to ResourceNotFoundException from X-Amzn-ErrorType.
func TestEKSSDKRoundTrip(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newEKSClient(t)

	created, err := client.CreateCluster(ctx, &awseks.CreateClusterInput{
		Name:    aws.String("example"),
		RoleArn: aws.String("arn:aws:iam::000000000000:role/eks"),
		ResourcesVpcConfig: &ekstypes.VpcConfigRequest{
			SubnetIds: []string{"subnet-aaaa", "subnet-bbbb"},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, created.Cluster)
	require.NotNil(t, created.Cluster.CreatedAt)
	assert.False(t, created.Cluster.CreatedAt.IsZero())
	require.NotNil(t, created.Cluster.Identity)
	require.NotNil(t, created.Cluster.Identity.Oidc)
	assert.NotEmpty(t, aws.ToString(created.Cluster.Identity.Oidc.Issuer))

	described, err := client.DescribeCluster(ctx, &awseks.DescribeClusterInput{Name: aws.String("example")})
	require.NoError(t, err)
	require.NotNil(t, described.Cluster)
	require.NotNil(t, described.Cluster.CreatedAt)
	assert.Equal(t, created.Cluster.CreatedAt.Unix(), described.Cluster.CreatedAt.Unix())

	listed, err := client.ListClusters(ctx, &awseks.ListClustersInput{})
	require.NoError(t, err)
	assert.Contains(t, listed.Clusters, "example")

	createdNG, err := client.CreateNodegroup(ctx, &awseks.CreateNodegroupInput{
		ClusterName:   aws.String("example"),
		NodegroupName: aws.String("ng-1"),
		NodeRole:      aws.String("arn:aws:iam::000000000000:role/NodeRole"),
		Subnets:       []string{"subnet-aaaa"},
	})
	require.NoError(t, err)
	require.NotNil(t, createdNG.Nodegroup)
	require.NotNil(t, createdNG.Nodegroup.CreatedAt)
	require.NotNil(t, createdNG.Nodegroup.ModifiedAt)

	describedNG, err := client.DescribeNodegroup(ctx, &awseks.DescribeNodegroupInput{
		ClusterName:   aws.String("example"),
		NodegroupName: aws.String("ng-1"),
	})
	require.NoError(t, err)
	require.NotNil(t, describedNG.Nodegroup)
	require.NotNil(t, describedNG.Nodegroup.CreatedAt)

	listedNG, err := client.ListNodegroups(ctx, &awseks.ListNodegroupsInput{ClusterName: aws.String("example")})
	require.NoError(t, err)
	assert.Contains(t, listedNG.Nodegroups, "ng-1")

	createdAddon, err := client.CreateAddon(ctx, &awseks.CreateAddonInput{
		ClusterName: aws.String("example"),
		AddonName:   aws.String("vpc-cni"),
	})
	require.NoError(t, err)
	require.NotNil(t, createdAddon.Addon)
	require.NotNil(t, createdAddon.Addon.CreatedAt)
	require.NotNil(t, createdAddon.Addon.ModifiedAt)

	describedAddon, err := client.DescribeAddon(ctx, &awseks.DescribeAddonInput{
		ClusterName: aws.String("example"),
		AddonName:   aws.String("vpc-cni"),
	})
	require.NoError(t, err)
	require.NotNil(t, describedAddon.Addon)
	require.NotNil(t, describedAddon.Addon.CreatedAt)

	listedAddons, err := client.ListAddons(ctx, &awseks.ListAddonsInput{ClusterName: aws.String("example")})
	require.NoError(t, err)
	assert.Contains(t, listedAddons.Addons, "vpc-cni")

	_, err = client.DeleteNodegroup(ctx, &awseks.DeleteNodegroupInput{
		ClusterName:   aws.String("example"),
		NodegroupName: aws.String("ng-1"),
	})
	require.NoError(t, err)
	_, err = client.DeleteAddon(ctx, &awseks.DeleteAddonInput{
		ClusterName: aws.String("example"),
		AddonName:   aws.String("vpc-cni"),
	})
	require.NoError(t, err)

	_, err = client.DeleteCluster(ctx, &awseks.DeleteClusterInput{Name: aws.String("example")})
	require.NoError(t, err)

	_, err = client.DescribeCluster(ctx, &awseks.DescribeClusterInput{Name: aws.String("example")})
	require.Error(t, err)
	var notFound *ekstypes.ResourceNotFoundException
	require.ErrorAs(t, err, &notFound)
	assert.Equal(t, "No cluster found for name: example.", aws.ToString(notFound.Message))
	var apiErr smithy.APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, "ResourceNotFoundException", apiErr.ErrorCode())

	_, err = client.DescribeCluster(ctx, &awseks.DescribeClusterInput{Name: aws.String("nope")})
	require.Error(t, err)
	notFound = nil
	require.ErrorAs(t, err, &notFound)
	assert.Equal(t, "No cluster found for name: nope.", aws.ToString(notFound.Message))

	_, err = client.DeleteCluster(ctx, &awseks.DeleteClusterInput{Name: aws.String("nope")})
	require.Error(t, err)
	notFound = nil
	if !errors.As(err, &notFound) {
		t.Fatalf("DeleteCluster missing error = %T (%v), want *types.ResourceNotFoundException", err, err)
	}
}
