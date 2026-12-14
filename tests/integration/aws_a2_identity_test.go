package integration_test

// A2 — identity, ARNs, qualifiers and cross-resource references.
//
// These tests pin the API-visible half of the wave: the returned ARN must be
// the one a client can hand back, every accepted SecretId form must resolve,
// and the not-found status must be the service's own.

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	awssm "github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSecretsManager_SecretIDForms(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newSMClient(t)

	created, err := c.CreateSecret(ctx, &awssm.CreateSecretInput{
		Name:         aws.String("service/db"),
		SecretString: aws.String("s3cr3t"),
	})
	require.NoError(t, err)
	fullARN := aws.ToString(created.ARN)
	require.True(t, strings.Contains(fullARN, ":secret:service/db-"),
		"CreateSecret returns the ARN with the random suffix, got %s", fullARN)

	partialARN := "arn:aws:secretsmanager:us-east-1:000000000000:secret:service/db"
	forms := map[string]string{
		"bare name":   "service/db",
		"full arn":    fullARN,
		"partial arn": partialARN,
	}
	for label, id := range forms {
		t.Run(label, func(t *testing.T) {
			desc, err := c.DescribeSecret(ctx, &awssm.DescribeSecretInput{SecretId: aws.String(id)})
			require.NoError(t, err)
			assert.Equal(t, fullARN, aws.ToString(desc.ARN))

			value, err := c.GetSecretValue(ctx, &awssm.GetSecretValueInput{SecretId: aws.String(id)})
			require.NoError(t, err)
			assert.Equal(t, "s3cr3t", aws.ToString(value.SecretString))
		})
	}

	// The returned ARN is also the update handle.
	_, err = c.PutSecretValue(ctx, &awssm.PutSecretValueInput{
		SecretId:     aws.String(fullARN),
		SecretString: aws.String("rotated"),
	})
	require.NoError(t, err)
	value, err := c.GetSecretValue(ctx, &awssm.GetSecretValueInput{SecretId: aws.String(fullARN)})
	require.NoError(t, err)
	assert.Equal(t, "rotated", aws.ToString(value.SecretString))
}

func TestIAM_PathBearingARNsRoundTrip(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newIAMClient(t)
	assume := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`

	role, err := c.CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName:                 aws.String("deploy"),
		AssumeRolePolicyDocument: aws.String(assume),
		Path:                     aws.String("/engineering/"),
	})
	require.NoError(t, err)
	wantRoleARN := "arn:aws:iam::000000000000:role/engineering/deploy"
	assert.Equal(t, wantRoleARN, aws.ToString(role.Role.Arn))
	assert.Equal(t, "/engineering/", aws.ToString(role.Role.Path))

	// Addressable by bare name and by the returned ARN.
	byName, err := c.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String("deploy")})
	require.NoError(t, err)
	assert.Equal(t, wantRoleARN, aws.ToString(byName.Role.Arn))
	byARN, err := c.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String(wantRoleARN)})
	require.NoError(t, err)
	assert.Equal(t, "deploy", aws.ToString(byARN.Role.RoleName))

	// IAM names are unique per account whatever the path.
	_, err = c.CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName:                 aws.String("deploy"),
		AssumeRolePolicyDocument: aws.String(assume),
		Path:                     aws.String("/other/"),
	})
	assertAWSErrorStatus(t, err, "EntityAlreadyExists", 409)

	user, err := c.CreateUser(ctx, &awsiam.CreateUserInput{
		UserName: aws.String("alice"),
		Path:     aws.String("/contractors/"),
	})
	require.NoError(t, err)
	assert.Equal(t, "arn:aws:iam::000000000000:user/contractors/alice", aws.ToString(user.User.Arn))

	group, err := c.CreateGroup(ctx, &awsiam.CreateGroupInput{
		GroupName: aws.String("admins"),
		Path:      aws.String("/ops/"),
	})
	require.NoError(t, err)
	assert.Equal(t, "arn:aws:iam::000000000000:group/ops/admins", aws.ToString(group.Group.Arn))

	policy, err := c.CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("read-bucket"),
		PolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[]}`),
		Path:           aws.String("/service/"),
	})
	require.NoError(t, err)
	wantPolicyARN := "arn:aws:iam::000000000000:policy/service/read-bucket"
	assert.Equal(t, wantPolicyARN, aws.ToString(policy.Policy.Arn))

	got, err := c.GetPolicy(ctx, &awsiam.GetPolicyInput{PolicyArn: aws.String(wantPolicyARN)})
	require.NoError(t, err)
	assert.Equal(t, "read-bucket", aws.ToString(got.Policy.PolicyName))

	profile, err := c.CreateInstanceProfile(ctx, &awsiam.CreateInstanceProfileInput{
		InstanceProfileName: aws.String("web-profile"),
		Path:                aws.String("/apps/"),
	})
	require.NoError(t, err)
	assert.Equal(t,
		"arn:aws:iam::000000000000:instance-profile/apps/web-profile",
		aws.ToString(profile.InstanceProfile.Arn))
}

func TestIAM_NoSuchEntityIs404(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newIAMClient(t)

	_, err := c.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String("absent-role")})
	assertAWSErrorStatus(t, err, "NoSuchEntity", 404)

	_, err = c.GetUser(ctx, &awsiam.GetUserInput{UserName: aws.String("absent-user")})
	assertAWSErrorStatus(t, err, "NoSuchEntity", 404)

	_, err = c.GetPolicy(ctx, &awsiam.GetPolicyInput{
		PolicyArn: aws.String("arn:aws:iam::000000000000:policy/absent"),
	})
	assertAWSErrorStatus(t, err, "NoSuchEntity", 404)
}

func TestIAM_AccessKeyQuotaAndUnknownUser(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newIAMClient(t)

	_, err := c.CreateAccessKey(ctx, &awsiam.CreateAccessKeyInput{
		UserName: aws.String("nobody"),
	})
	assertAWSErrorStatus(t, err, "NoSuchEntity", 404)

	_, err = c.CreateUser(ctx, &awsiam.CreateUserInput{UserName: aws.String("keyuser")})
	require.NoError(t, err)

	var keys []string
	for i := 0; i < 2; i++ {
		out, err := c.CreateAccessKey(ctx, &awsiam.CreateAccessKeyInput{
			UserName: aws.String("keyuser"),
		})
		require.NoError(t, err)
		keys = append(keys, aws.ToString(out.AccessKey.AccessKeyId))
	}
	_, err = c.CreateAccessKey(ctx, &awsiam.CreateAccessKeyInput{
		UserName: aws.String("keyuser"),
	})
	assertAWSErrorStatus(t, err, "LimitExceeded", 409)

	// The quota is a count, not a latch: deleting one key frees a slot.
	_, err = c.DeleteAccessKey(ctx, &awsiam.DeleteAccessKeyInput{
		UserName:    aws.String("keyuser"),
		AccessKeyId: aws.String(keys[0]),
	})
	require.NoError(t, err)
	_, err = c.CreateAccessKey(ctx, &awsiam.CreateAccessKeyInput{
		UserName: aws.String("keyuser"),
	})
	require.NoError(t, err)
}

func TestLambda_NotFoundIs404(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newLambdaClient(t)

	_, err := c.GetFunction(ctx, &awslambda.GetFunctionInput{
		FunctionName: aws.String("absent-fn"),
	})
	assertAWSErrorStatus(t, err, "ResourceNotFoundException", 404)

	_, err = c.GetFunctionConfiguration(ctx, &awslambda.GetFunctionConfigurationInput{
		FunctionName: aws.String("absent-fn"),
	})
	assertAWSErrorStatus(t, err, "ResourceNotFoundException", 404)

	_, err = c.GetAlias(ctx, &awslambda.GetAliasInput{
		FunctionName: aws.String("absent-fn"),
		Name:         aws.String("live"),
	})
	assertAWSErrorStatus(t, err, "ResourceNotFoundException", 404)
}
