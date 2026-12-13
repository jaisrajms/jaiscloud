package integration_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatch4_IAMServiceLinkedRole(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newIAMClient(t)

	out, err := client.CreateServiceLinkedRole(ctx, &awsiam.CreateServiceLinkedRoleInput{
		AWSServiceName: aws.String("elasticloadbalancing.amazonaws.com"),
	})
	require.NoError(t, err)
	require.NotNil(t, out.Role)
	role := out.Role
	assert.Equal(t, "AWSServiceRoleForElasticLoadBalancing", aws.ToString(role.RoleName))
	assert.Equal(t, "/aws-service-role/elasticloadbalancing.amazonaws.com/", aws.ToString(role.Path))
	assert.Contains(t, aws.ToString(role.Arn), ":role/aws-service-role/elasticloadbalancing.amazonaws.com/")
	assert.NotEmpty(t, aws.ToString(role.RoleId))
	assert.NotEmpty(t, aws.ToString(role.Description))
	require.NotNil(t, role.CreateDate)

	// Duplicate creation is InvalidInput, not a second role.
	_, err = client.CreateServiceLinkedRole(ctx, &awsiam.CreateServiceLinkedRoleInput{
		AWSServiceName: aws.String("elasticloadbalancing.amazonaws.com"),
	})
	assertAWSError(t, err, "InvalidInput")

	// GetRole resolves the bare RoleName even though the ARN carries the path.
	got, err := client.GetRole(ctx, &awsiam.GetRoleInput{
		RoleName: aws.String("AWSServiceRoleForElasticLoadBalancing"),
	})
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(role.Arn), aws.ToString(got.Role.Arn))

	deleted, err := client.DeleteServiceLinkedRole(ctx, &awsiam.DeleteServiceLinkedRoleInput{
		RoleName: aws.String("AWSServiceRoleForElasticLoadBalancing"),
	})
	require.NoError(t, err)
	require.NotEmpty(t, aws.ToString(deleted.DeletionTaskId))

	status, err := client.GetServiceLinkedRoleDeletionStatus(ctx, &awsiam.GetServiceLinkedRoleDeletionStatusInput{
		DeletionTaskId: deleted.DeletionTaskId,
	})
	require.NoError(t, err)
	assert.Equal(t, iamtypes.DeletionTaskStatusTypeSucceeded, status.Status)

	_, err = client.GetRole(ctx, &awsiam.GetRoleInput{
		RoleName: aws.String("AWSServiceRoleForElasticLoadBalancing"),
	})
	assertAWSError(t, err, "NoSuchEntity")
}

func TestBatch4_IAMPolicyAndInstanceProfileTags(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newIAMClient(t)

	created, err := client.CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("batch4-tagged"),
		PolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[]}`),
		Tags:           []iamtypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
	arn := aws.ToString(created.Policy.Arn)

	got, err := client.GetPolicy(ctx, &awsiam.GetPolicyInput{PolicyArn: aws.String(arn)})
	require.NoError(t, err)
	require.Len(t, got.Policy.Tags, 1)
	assert.Equal(t, "env", aws.ToString(got.Policy.Tags[0].Key))

	_, err = client.TagPolicy(ctx, &awsiam.TagPolicyInput{
		PolicyArn: aws.String(arn),
		Tags:      []iamtypes.Tag{{Key: aws.String("team"), Value: aws.String("db")}},
	})
	require.NoError(t, err)
	tags, err := client.ListPolicyTags(ctx, &awsiam.ListPolicyTagsInput{PolicyArn: aws.String(arn)})
	require.NoError(t, err)
	require.Len(t, tags.Tags, 2)
	assert.False(t, tags.IsTruncated)

	_, err = client.UntagPolicy(ctx, &awsiam.UntagPolicyInput{
		PolicyArn: aws.String(arn),
		TagKeys:   []string{"env"},
	})
	require.NoError(t, err)
	tags, err = client.ListPolicyTags(ctx, &awsiam.ListPolicyTagsInput{PolicyArn: aws.String(arn)})
	require.NoError(t, err)
	require.Len(t, tags.Tags, 1)

	// AWS-managed policies are read-only.
	_, err = client.TagPolicy(ctx, &awsiam.TagPolicyInput{
		PolicyArn: aws.String("arn:aws:iam::aws:policy/ReadOnlyAccess"),
		Tags:      []iamtypes.Tag{{Key: aws.String("a"), Value: aws.String("b")}},
	})
	assertAWSError(t, err, "AccessDenied")

	profile, err := client.CreateInstanceProfile(ctx, &awsiam.CreateInstanceProfileInput{
		InstanceProfileName: aws.String("batch4-profile"),
		Tags:                []iamtypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
	require.Len(t, profile.InstanceProfile.Tags, 1)

	_, err = client.TagInstanceProfile(ctx, &awsiam.TagInstanceProfileInput{
		InstanceProfileName: aws.String("batch4-profile"),
		Tags:                []iamtypes.Tag{{Key: aws.String("team"), Value: aws.String("db")}},
	})
	require.NoError(t, err)
	ptags, err := client.ListInstanceProfileTags(ctx, &awsiam.ListInstanceProfileTagsInput{
		InstanceProfileName: aws.String("batch4-profile"),
	})
	require.NoError(t, err)
	require.Len(t, ptags.Tags, 2)

	_, err = client.UntagInstanceProfile(ctx, &awsiam.UntagInstanceProfileInput{
		InstanceProfileName: aws.String("batch4-profile"),
		TagKeys:             []string{"env"},
	})
	require.NoError(t, err)
	gotProfile, err := client.GetInstanceProfile(ctx, &awsiam.GetInstanceProfileInput{
		InstanceProfileName: aws.String("batch4-profile"),
	})
	require.NoError(t, err)
	require.Len(t, gotProfile.InstanceProfile.Tags, 1)
}

func TestBatch4_IAMCLI(t *testing.T) {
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

	var slr struct {
		Role struct {
			RoleName string `json:"RoleName"`
			Path     string `json:"Path"`
			Arn      string `json:"Arn"`
		} `json:"Role"`
	}
	require.NoError(t, json.Unmarshal(run("iam", "create-service-linked-role",
		"--aws-service-name", "lambda.amazonaws.com", "--output", "json"), &slr))
	assert.Equal(t, "AWSServiceRoleForLambda", slr.Role.RoleName)
	assert.Equal(t, "/aws-service-role/lambda.amazonaws.com/", slr.Role.Path)

	var got struct {
		Role struct {
			Arn string `json:"Arn"`
		} `json:"Role"`
	}
	require.NoError(t, json.Unmarshal(run("iam", "get-role",
		"--role-name", "AWSServiceRoleForLambda", "--output", "json"), &got))
	assert.Equal(t, slr.Role.Arn, got.Role.Arn)
}
