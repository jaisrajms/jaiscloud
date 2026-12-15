package iam_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awssts "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const rootAssumeRoleTrust = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"sts:AssumeRole"}]}`

func assumeRoleCreds(t *testing.T, root *sdkClients, roleARN, sessionName, policy string) (testCreds, string) {
	t.Helper()
	input := &awssts.AssumeRoleInput{
		RoleArn:         aws.String(roleARN),
		RoleSessionName: aws.String(sessionName),
	}
	if policy != "" {
		input.Policy = aws.String(policy)
	}
	out, err := root.STS().AssumeRole(context.Background(), input)
	require.NoError(t, err)
	require.NotNil(t, out.Credentials)
	return testCreds{
		AccessKeyID:     aws.ToString(out.Credentials.AccessKeyId),
		SecretAccessKey: aws.ToString(out.Credentials.SecretAccessKey),
		SessionToken:    aws.ToString(out.Credentials.SessionToken),
	}, aws.ToString(out.AssumedRoleUser.Arn)
}

func TestS3ListBucketsPolicyEvaluation(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)

	_, noPolicyCreds := hardEnv.createUser(t, "buckets-no-policy")
	_, err := hardEnv.clients(t, noPolicyCreds).S3().ListBuckets(ctx, nil)
	requireAPIError(t, err, 403, "AccessDenied", "s3:ListAllMyBuckets")

	managedOut, err := root.IAM().CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("ListAllBuckets"),
		PolicyDocument: aws.String(allowPolicy("s3:ListAllMyBuckets", "*")),
	})
	require.NoError(t, err)
	policyARN := aws.ToString(managedOut.Policy.Arn)

	_, attachedCreds := hardEnv.createUser(t, "buckets-attached")
	_, err = root.IAM().AttachUserPolicy(ctx, &awsiam.AttachUserPolicyInput{
		UserName:  aws.String("buckets-attached"),
		PolicyArn: aws.String(policyARN),
	})
	require.NoError(t, err)
	_, err = hardEnv.clients(t, attachedCreds).S3().ListBuckets(ctx, nil)
	require.NoError(t, err)

	// An explicit inline deny overrides the attached managed allow.
	_, err = root.IAM().PutUserPolicy(ctx, &awsiam.PutUserPolicyInput{
		UserName:       aws.String("buckets-attached"),
		PolicyName:     aws.String("deny-list-buckets"),
		PolicyDocument: aws.String(policyDoc(statement("Deny", "s3:ListAllMyBuckets", "*"))),
	})
	require.NoError(t, err)
	_, err = hardEnv.clients(t, attachedCreds).S3().ListBuckets(ctx, nil)
	requireAPIError(t, err, 403, "AccessDenied", "s3:ListAllMyBuckets", "explicit deny")

	_, err = root.IAM().DeleteUserPolicy(ctx, &awsiam.DeleteUserPolicyInput{
		UserName:   aws.String("buckets-attached"),
		PolicyName: aws.String("deny-list-buckets"),
	})
	require.NoError(t, err)
	_, err = hardEnv.clients(t, attachedCreds).S3().ListBuckets(ctx, nil)
	require.NoError(t, err)

	_, wildcardCreds := hardEnv.createUser(t, "buckets-wildcard",
		inline("s3-wildcard", allowPolicy("s3:*", "*")))
	_, err = hardEnv.clients(t, wildcardCreds).S3().ListBuckets(ctx, nil)
	require.NoError(t, err)
}

func TestAssumedRolePolicyAndSessionPolicy(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)

	roleOut, err := root.IAM().CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName:                 aws.String("assumed-policy-role"),
		AssumeRolePolicyDocument: aws.String(rootAssumeRoleTrust),
	})
	require.NoError(t, err)
	roleARN := aws.ToString(roleOut.Role.Arn)

	noPolicyCreds, _ := assumeRoleCreds(t, root, roleARN, "no-policy", "")
	_, err = hardEnv.clients(t, noPolicyCreds).S3().ListBuckets(ctx, nil)
	requireAPIError(t, err, 403, "AccessDenied", "s3:ListAllMyBuckets")

	_, err = root.IAM().PutRolePolicy(ctx, &awsiam.PutRolePolicyInput{
		RoleName:       aws.String("assumed-policy-role"),
		PolicyName:     aws.String("allow-list-buckets"),
		PolicyDocument: aws.String(allowPolicy("s3:ListAllMyBuckets", "*")),
	})
	require.NoError(t, err)

	allowedCreds, _ := assumeRoleCreds(t, root, roleARN, "with-policy", "")
	_, err = hardEnv.clients(t, allowedCreds).S3().ListBuckets(ctx, nil)
	require.NoError(t, err)

	sessionDeny := policyDoc(
		statement("Allow", "s3:ListAllMyBuckets", "*"),
		statement("Deny", "s3:ListAllMyBuckets", "*"),
	)
	deniedCreds, _ := assumeRoleCreds(t, root, roleARN, "session-deny", sessionDeny)
	_, err = hardEnv.clients(t, deniedCreds).S3().ListBuckets(ctx, nil)
	requireAPIError(t, err, 403, "AccessDenied", "s3:ListAllMyBuckets", "explicit deny")
}

func TestRoleSessionPolicyPrefixConditionRestrictsListing(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)

	const bucket = "iam-prefix-session-bucket"
	const allowedPrefix = "reports/2024/"
	const deniedPrefix = "other/2024/"
	allowedKey := allowedPrefix + "summary.json"
	deniedKey := deniedPrefix + "summary.json"
	bucketARN := "arn:aws:s3:::" + bucket

	_, err := root.S3().CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	for _, key := range []string{allowedKey, deniedKey} {
		_, err = root.S3().PutObject(ctx, &awss3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader("{}"),
		})
		require.NoError(t, err)
	}

	roleOut, err := root.IAM().CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName:                 aws.String("prefix-session-role"),
		AssumeRolePolicyDocument: aws.String(rootAssumeRoleTrust),
	})
	require.NoError(t, err)
	roleARN := aws.ToString(roleOut.Role.Arn)

	rolePolicy := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"s3:ListBucket","Resource":%q},
		{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject"],"Resource":%q}
	]}`, bucketARN, bucketARN+"/*")
	_, err = root.IAM().PutRolePolicy(ctx, &awsiam.PutRolePolicyInput{
		RoleName:       aws.String("prefix-session-role"),
		PolicyName:     aws.String("bucket-access"),
		PolicyDocument: aws.String(rolePolicy),
	})
	require.NoError(t, err)

	sessionPolicy := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"s3:ListBucket","Resource":%q,
		 "Condition":{"StringLike":{"s3:prefix":[%q,%q]}}},
		{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject"],"Resource":%q}
	]}`, bucketARN, allowedPrefix, allowedPrefix+"*", bucketARN+"/"+allowedPrefix+"*")
	sessionCreds, _ := assumeRoleCreds(t, root, roleARN, "prefix-session", sessionPolicy)
	sessionS3 := hardEnv.clients(t, sessionCreds).S3()

	listed, err := sessionS3.ListObjectsV2(ctx, &awss3.ListObjectsV2Input{
		Bucket: aws.String(bucket), Prefix: aws.String(allowedPrefix),
	})
	require.NoError(t, err)
	var keys []string
	for _, obj := range listed.Contents {
		keys = append(keys, aws.ToString(obj.Key))
	}
	assert.Contains(t, keys, allowedKey)
	assert.NotContains(t, keys, deniedKey)

	_, err = sessionS3.ListObjectsV2(ctx, &awss3.ListObjectsV2Input{
		Bucket: aws.String(bucket), Prefix: aws.String(deniedPrefix),
	})
	requireAPIError(t, err, 403, "AccessDenied", "s3:ListBucket")

	// The session policy has no unconditional ListBucket grant, so listing
	// without a matching prefix is denied as well.
	_, err = sessionS3.ListObjectsV2(ctx, &awss3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
	})
	requireAPIError(t, err, 403, "AccessDenied", "s3:ListBucket")
}

func TestRoleSessionPrincipalArnIncludesRolePath(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)

	const roleName = "path-session-role"
	roleOut, err := root.IAM().CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName:                 aws.String(roleName),
		Path:                     aws.String("/team/"),
		AssumeRolePolicyDocument: aws.String(rootAssumeRoleTrust),
	})
	require.NoError(t, err)
	roleARN := aws.ToString(roleOut.Role.Arn)
	assert.Equal(t, "arn:aws:iam::000000000000:role/team/"+roleName, roleARN)

	sessionCreds, sessionARN := assumeRoleCreds(t, root, roleARN, "principal-arn", "")
	require.NotEmpty(t, sessionARN)
	assert.NotEqual(t, roleARN, sessionARN)

	rolePolicy := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"iam:ListUsers","Resource":"*",
		 "Condition":{"ArnEquals":{"aws:PrincipalArn":%q}}},
		{"Effect":"Allow","Action":"iam:ListRoles","Resource":"*",
		 "Condition":{"ArnEquals":{"aws:PrincipalArn":%q}}},
		{"Effect":"Allow","Action":"iam:ListGroups","Resource":"*"},
		{"Effect":"Deny","Action":"iam:ListGroups","Resource":"*",
		 "Condition":{"ArnEquals":{"aws:PrincipalArn":%q}}}
	]}`, roleARN, sessionARN, roleARN)
	_, err = root.IAM().PutRolePolicy(ctx, &awsiam.PutRolePolicyInput{
		RoleName:       aws.String(roleName),
		PolicyName:     aws.String("principal-arn"),
		PolicyDocument: aws.String(rolePolicy),
	})
	require.NoError(t, err)

	sessionIAM := hardEnv.clients(t, sessionCreds).IAM()
	_, err = sessionIAM.ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)

	// A condition keyed on the assumed-role session ARN must not match.
	_, err = sessionIAM.ListRoles(ctx, &awsiam.ListRolesInput{})
	requireAPIError(t, err, 403, "AccessDenied", "iam:ListRoles")

	// A deny keyed on the role ARN (including its path) must fire.
	_, err = sessionIAM.ListGroups(ctx, &awsiam.ListGroupsInput{})
	requireAPIError(t, err, 403, "AccessDenied", "iam:ListGroups", "explicit deny")
}

func TestDeactivatedAccessKeyRejectedUntilReactivated(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)

	const userName = "deactivation-user"
	_, creds := hardEnv.createUser(t, userName)
	caller := hardEnv.clients(t, creds)

	_, err := caller.STS().GetCallerIdentity(ctx, nil)
	require.NoError(t, err)

	_, err = root.IAM().UpdateAccessKey(ctx, &awsiam.UpdateAccessKeyInput{
		UserName:    aws.String(userName),
		AccessKeyId: aws.String(creds.AccessKeyID),
		Status:      iamtypes.StatusTypeInactive,
	})
	require.NoError(t, err)

	_, err = caller.STS().GetCallerIdentity(ctx, nil)
	requireAPIError(t, err, 403, "InvalidClientTokenId")
	_, err = caller.S3().ListBuckets(ctx, nil)
	requireAPIError(t, err, 403, "InvalidAccessKeyId")

	_, err = root.IAM().UpdateAccessKey(ctx, &awsiam.UpdateAccessKeyInput{
		UserName:    aws.String(userName),
		AccessKeyId: aws.String(creds.AccessKeyID),
		Status:      iamtypes.StatusTypeActive,
	})
	require.NoError(t, err)
	_, err = caller.STS().GetCallerIdentity(ctx, nil)
	require.NoError(t, err)
}

func TestServiceDenialProtocolEnvelopes(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()

	_, deniedCreds := hardEnv.createUser(t, "protocol-denied")
	denied := hardEnv.clients(t, deniedCreds)

	// AWS JSON 1.0: SQS denials use HTTP 400 and AccessDeniedException.
	_, err := denied.SQS().ListQueues(ctx, nil)
	requireAPIError(t, err, 400, "AccessDeniedException", "sqs:ListQueues")

	// AWS JSON 1.1: Secrets Manager denials also use HTTP 400.
	_, err = denied.Secrets().ListSecrets(ctx, nil)
	requireAPIError(t, err, 400, "AccessDeniedException", "secretsmanager:ListSecrets")

	// REST-JSON: Lambda denials remain HTTP 403 with AccessDeniedException.
	_, err = denied.Lambda().ListFunctions(ctx, nil)
	requireAPIError(t, err, 403, "AccessDeniedException", "lambda:ListFunctions")
	requireResponseHeader(t, err, "X-Amzn-Errortype", "AccessDeniedException")

	// Query protocol: IAM denials remain HTTP 403 with AccessDenied.
	_, err = denied.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	requireAPIError(t, err, 403, "AccessDenied", "iam:ListUsers")
}
