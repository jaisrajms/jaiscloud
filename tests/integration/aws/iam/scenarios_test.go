package iam_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscognitoidentity "github.com/aws/aws-sdk-go-v2/service/cognitoidentity"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awssts "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultOffParity(t *testing.T) {
	offEnv.reset(t)
	ctx := context.Background()
	root := offEnv.root(t)
	_, restricted := offEnv.createUser(t, "off-restricted")

	// With both auth flags off, an IAM user with no policy is still served.
	_, err := offEnv.clients(t, restricted).IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)

	// Unknown credentials and wrong secrets are not validated when flags are off.
	bogus := offEnv.clients(t, testCreds{AccessKeyID: "AKIAUNKNOWN000000001", SecretAccessKey: "wrong"})
	_, err = bogus.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)

	// The deployer is opt-in and absent when the seed flag is off.
	_, err = root.IAM().GetUser(ctx, &awsiam.GetUserInput{UserName: aws.String("jaiscloud-deployer")})
	requireAPIError(t, err, 404, "NoSuchEntity")
}

func TestSignatureOnlyDoesNotEnforcePolicies(t *testing.T) {
	sigOnlyEnv.reset(t)
	ctx := context.Background()
	_, restricted := sigOnlyEnv.createUser(t, "sig-only-restricted")

	// Correctly signed IAM user credentials authenticate but no policy is evaluated.
	_, err := sigOnlyEnv.clients(t, restricted).IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)

	// Wrong secret is rejected by signature validation.
	wrong := sigOnlyEnv.clients(t, testCreds{AccessKeyID: "test", SecretAccessKey: "wrong"})
	_, err = wrong.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	requireAPIError(t, err, 403, "SignatureDoesNotMatch")

	// Unknown access key is rejected.
	unknown := sigOnlyEnv.clients(t, testCreds{AccessKeyID: "AKIAUNKNOWNKEY000001", SecretAccessKey: "secret"})
	_, err = unknown.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	requireAPIError(t, err, 403, "InvalidClientTokenId")

	// Unsigned requests pass authentication (signature verification checks only signed requests).
	form := url.Values{"Action": {"ListUsers"}, "Version": {"2010-05-08"}}
	resp, err := http.Post(sigOnlyEnv.base+"/", "application/x-www-form-urlencoded", strings.NewReader(form.Encode()))
	require.NoError(t, err)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
}

func TestEnforcementOnlyDoesNotVerifySignaturesAndWarns(t *testing.T) {
	dir := t.TempDir()
	env, err := startServerAt(0, dir, "", false, "--aws-iam-enforcement", "--log-level=info")
	require.NoError(t, err)
	t.Cleanup(func() { env.stop(true) })
	ctx := context.Background()

	// The startup banner explicitly warns that signatures are not verified.
	assert.Contains(t, env.out.String(),
		"warning: IAM enforcement without signature validation does not verify caller credentials")

	_, deniedCreds := env.createUser(t, "enf-only-denied")
	_, err = env.clients(t, deniedCreds).IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	requireAPIError(t, err, 403, "AccessDenied", "iam:ListUsers")

	_, allowedCreds := env.createUser(t, "enf-only-allowed",
		inline("list", allowPolicy("iam:ListUsers", "*")))
	// Access-key identity is resolved, but the request signature is not checked:
	// signing the same access key with the wrong secret still succeeds.
	wrongSecret := testCreds{AccessKeyID: allowedCreds.AccessKeyID, SecretAccessKey: "wrong-secret"}
	_, err = env.clients(t, wrongSecret).IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)

	unknown := env.clients(t, testCreds{AccessKeyID: "AKIAUNKNOWNENF000001", SecretAccessKey: "whatever"})
	_, err = unknown.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	requireAPIError(t, err, 403, "InvalidClientTokenId")
}

func TestSoftModeAllowsPolicyDenialsButStillRejectsBadCredentials(t *testing.T) {
	softEnv.reset(t)
	ctx := context.Background()
	root := softEnv.root(t)
	const bucket = "iam-soft-bucket"
	_, err := root.S3().CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	for key, body := range map[string]string{
		"doc":           "soft-body",
		"explicit.txt":  "explicit-body",
		"rp-denied.txt": "rp-body",
	} {
		_, err = root.S3().PutObject(ctx, &awss3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader(body),
		})
		require.NoError(t, err)
	}
	// Resource-policy explicit deny on one object.
	_, err = root.S3().PutBucketPolicy(ctx, &awss3.PutBucketPolicyInput{
		Bucket: aws.String(bucket),
		Policy: aws.String(policyDoc(
			fmt.Sprintf(`{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::%s/rp-denied.txt"}`, bucket),
		)),
	})
	require.NoError(t, err)
	_, restricted := softEnv.createUser(t, "soft-restricted")
	_, explicit := softEnv.createUser(t, "soft-explicit",
		inline("allow-deny", allowDenyPolicy("s3:*", "*", "s3:GetObject", "arn:aws:s3:::"+bucket+"/explicit.txt")))
	_, resourceDenied := softEnv.createUser(t, "soft-resource-denied",
		inline("allow-read", allowPolicy("s3:GetObject", "arn:aws:s3:::"+bucket+"/*")))

	logStart := len(softEnv.out.String())
	// A policy denial is logged and allowed through in soft mode.
	out, err := softEnv.clients(t, restricted).S3().GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("doc"),
	})
	require.NoError(t, err)
	data, err := io.ReadAll(out.Body)
	out.Body.Close()
	require.NoError(t, err)
	assert.Equal(t, "soft-body", string(data))
	denyLog := softEnv.out.String()[logStart:]
	for _, want := range []string{
		"soft mode", "soft_mode=true", "action=s3:GetObject", "explicit=false",
		"decision=implicitDeny", "service=s3",
	} {
		assert.Contains(t, denyLog, want, "soft deny log: %s", denyLog)
	}
	status, _, metrics := softEnv.request(t, http.MethodGet, "/metrics", nil, "")
	require.Equal(t, http.StatusOK, status)
	assert.Contains(t, metrics,
		`jaiscloud_auth_denials_total{action="GetObject",cloud="aws",phase="authz",reason="implicitDeny",service="s3",soft="true"}`)

	// Identity-policy explicit deny is also allowed and logged in soft mode.
	logStart = len(softEnv.out.String())
	_, err = softEnv.clients(t, explicit).S3().GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("explicit.txt"),
	})
	require.NoError(t, err)
	explicitLog := softEnv.out.String()[logStart:]
	for _, want := range []string{
		"soft mode", "soft_mode=true", "action=s3:GetObject", "explicit=true",
		"decision=explicitDeny",
	} {
		assert.Contains(t, explicitLog, want, "soft explicit-deny log: %s", explicitLog)
	}
	status, _, metrics = softEnv.request(t, http.MethodGet, "/metrics", nil, "")
	require.Equal(t, http.StatusOK, status)
	assert.Contains(t, metrics,
		`jaiscloud_auth_denials_total{action="GetObject",cloud="aws",phase="authz",reason="explicitDeny",service="s3",soft="true"}`)

	// Resource-policy explicit deny is allowed and logged with the policy type.
	logStart = len(softEnv.out.String())
	_, err = softEnv.clients(t, resourceDenied).S3().GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("rp-denied.txt"),
	})
	require.NoError(t, err)
	rpLog := softEnv.out.String()[logStart:]
	for _, want := range []string{
		"soft mode", "soft_mode=true", "action=s3:GetObject", "explicit=true",
		"decision=explicitDeny", "resource-based policy",
	} {
		assert.Contains(t, rpLog, want, "soft resource-policy deny log: %s", rpLog)
	}

	_, err = softEnv.clients(t, restricted).IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)

	// Authentication failures are still hard failures in soft mode.
	unknown := softEnv.clients(t, testCreds{AccessKeyID: "AKIAUNKNOWNKEY000002", SecretAccessKey: "secret"})
	_, err = unknown.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	requireAPIError(t, err, 403, "InvalidClientTokenId")

	wrong := softEnv.clients(t, testCreds{AccessKeyID: "test", SecretAccessKey: "wrong"})
	_, err = wrong.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	requireAPIError(t, err, 403, "SignatureDoesNotMatch")
}

func TestEnforcementMissingCredentialsNoAuthPermissionlessAndAnonymousS3(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)

	// Missing credentials are rejected for ordinary Query and JSON protocols.
	status, _, body := hardEnv.request(t, http.MethodPost, "/",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
		"Action=ListUsers&Version=2010-05-08")
	require.Equal(t, http.StatusForbidden, status, body)
	assert.Contains(t, body, "MissingAuthenticationToken")
	assert.NotContains(t, body, "MissingAuthenticationTokenException")

	status, _, body = hardEnv.request(t, http.MethodPost, "/",
		map[string]string{
			"Content-Type": "application/x-amz-json-1.0",
			"X-Amz-Target": "DynamoDB_20120810.ListTables",
		},
		`{}`)
	require.Equal(t, http.StatusForbidden, status, body)
	assert.Contains(t, body, "MissingAuthenticationTokenException")

	// Unsigned no-auth operation (Cognito Identity GetId) is allowed without a credential.
	poolOut, err := root.CognitoIdentity().CreateIdentityPool(ctx, &awscognitoidentity.CreateIdentityPoolInput{
		IdentityPoolName:               aws.String("iam-unsigned-pool"),
		AllowUnauthenticatedIdentities: true,
	})
	require.NoError(t, err)
	poolID := aws.ToString(poolOut.IdentityPoolId)
	require.NotEmpty(t, poolID)
	status, _, body = hardEnv.request(t, http.MethodPost, "/",
		map[string]string{
			"Content-Type": "application/x-amz-json-1.1",
			"X-Amz-Target": "AWSCognitoIdentityService.GetId",
		},
		fmt.Sprintf(`{"IdentityPoolId":%q,"AccountId":"000000000000"}`, poolID))
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "IdentityId")

	// Permissionless GetSessionToken still requires credentials but no IAM grant.
	_, noPolicy := hardEnv.createUser(t, "session-token-no-policy")
	sessionOut, err := hardEnv.clients(t, noPolicy).STS().GetSessionToken(ctx, &awssts.GetSessionTokenInput{
		DurationSeconds: aws.Int32(900),
	})
	require.NoError(t, err)
	require.NotNil(t, sessionOut.Credentials)
	assert.NotEmpty(t, aws.ToString(sessionOut.Credentials.AccessKeyId))
	assert.NotEmpty(t, aws.ToString(sessionOut.Credentials.SecretAccessKey))
	assert.NotEmpty(t, aws.ToString(sessionOut.Credentials.SessionToken))

	// Anonymous S3 is evaluated against bucket policy: public allows, private denies.
	const publicBucket = "iam-anon-public"
	const privateBucket = "iam-anon-private"
	for _, b := range []string{publicBucket, privateBucket} {
		_, err := root.S3().CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(b)})
		require.NoError(t, err)
		_, err = root.S3().PutObject(ctx, &awss3.PutObjectInput{
			Bucket: aws.String(b), Key: aws.String("hello.txt"), Body: strings.NewReader("anonymous-body"),
		})
		require.NoError(t, err)
	}
	_, err = root.S3().PutBucketPolicy(ctx, &awss3.PutBucketPolicyInput{
		Bucket: aws.String(publicBucket),
		Policy: aws.String(policyDoc(fmt.Sprintf(
			`{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::%s/*"}`, publicBucket))),
	})
	require.NoError(t, err)
	status, _, body = hardEnv.request(t, http.MethodGet, "/"+publicBucket+"/hello.txt", nil, "")
	require.Equal(t, http.StatusOK, status, body)
	assert.Equal(t, "anonymous-body", body)
	status, _, body = hardEnv.request(t, http.MethodGet, "/"+privateBucket+"/hello.txt", nil, "")
	require.Equal(t, http.StatusForbidden, status, body)
	assert.Contains(t, body, "AccessDenied")
}

func TestDeployerSeedDeterministicAndIdempotentAcrossReset(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)

	userOut, err := root.IAM().GetUser(ctx, &awsiam.GetUserInput{UserName: aws.String("jaiscloud-deployer")})
	require.NoError(t, err)
	assert.Contains(t, aws.ToString(userOut.User.Arn), "arn:aws:iam::000000000000:user/jaiscloud-deployer")

	attached, err := root.IAM().ListAttachedUserPolicies(ctx, &awsiam.ListAttachedUserPoliciesInput{
		UserName: aws.String("jaiscloud-deployer"),
	})
	require.NoError(t, err)
	foundAdmin := false
	for _, p := range attached.AttachedPolicies {
		if aws.ToString(p.PolicyArn) == "arn:aws:iam::aws:policy/AdministratorAccess" {
			foundAdmin = true
		}
	}
	assert.True(t, foundAdmin, "deployer must have AdministratorAccess attached")

	deployer := hardEnv.clients(t, testCreds{
		AccessKeyID:     "AKIAJSCLOUDDEPLOY001",
		SecretAccessKey: "jaiscloud-deployer-secret-key-0000000001",
	})
	_, err = deployer.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)

	// Idempotent across admin reset: still present exactly once, same key works.
	hardEnv.reset(t)
	users, err := root.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)
	count := 0
	for _, u := range users.Users {
		if aws.ToString(u.UserName) == "jaiscloud-deployer" {
			count++
		}
	}
	assert.Equal(t, 1, count)
	_, err = deployer.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)
}

func TestEnforcementErrorEnvelopes(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	const bucket = "iam-err-bucket"
	_, err := root.S3().CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	_, err = root.S3().PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("doc"), Body: strings.NewReader("x"),
	})
	require.NoError(t, err)
	_, denied := hardEnv.createUser(t, "errors-denied")
	c := hardEnv.clients(t, denied)

	// AWS JSON 1.0/1.1 target protocols: HTTP 400 AccessDeniedException.
	_, err = c.Dynamo().ListTables(ctx, nil)
	requireAPIError(t, err, 400, "AccessDeniedException", "dynamodb:ListTables", "not authorized")
	_, err = c.SQS().ListQueues(ctx, nil)
	requireAPIError(t, err, 400, "AccessDeniedException", "sqs:ListQueues", "not authorized")

	// Query/XML: HTTP 403 AccessDenied (IAM) and AuthorizationError (SNS).
	_, err = c.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	requireAPIError(t, err, 403, "AccessDenied", "iam:ListUsers", "not authorized")
	_, err = c.SNS().ListTopics(ctx, nil)
	requireAPIError(t, err, 403, "AuthorizationError", "sns:ListTopics", "not authorized")

	// REST-JSON: HTTP 403 AccessDeniedException with X-Amzn-Errortype header.
	_, err = c.Lambda().ListFunctions(ctx, nil)
	requireAPIError(t, err, 403, "AccessDeniedException", "lambda:ListFunctions", "not authorized")
	requireResponseHeader(t, err, "X-Amzn-Errortype", "AccessDeniedException")

	// REST-XML: HTTP 403 AccessDenied (S3, Route53).
	_, err = c.S3().GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("doc")})
	requireAPIError(t, err, 403, "AccessDenied", "s3:GetObject", "not authorized")
	_, err = c.Route53().ListHostedZones(ctx, nil)
	requireAPIError(t, err, 403, "AccessDenied", "route53:ListHostedZones", "not authorized")

	// EC2 Query: HTTP 403 UnauthorizedOperation.
	_, err = c.EC2().DescribeVpcs(ctx, nil)
	requireAPIError(t, err, 403, "UnauthorizedOperation", "ec2:DescribeVpcs", "not authorized")

	// Authentication envelopes under signature validation.
	wrong := hardEnv.clients(t, testCreds{AccessKeyID: "test", SecretAccessKey: "wrong"})
	_, err = wrong.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	requireAPIError(t, err, 403, "SignatureDoesNotMatch")
	unknown := hardEnv.clients(t, testCreds{AccessKeyID: "AKIAUNKNOWNKEY000003", SecretAccessKey: "secret"})
	_, err = unknown.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	requireAPIError(t, err, 403, "InvalidClientTokenId")
	_, err = unknown.S3().ListBuckets(ctx, nil)
	requireAPIError(t, err, 403, "InvalidAccessKeyId")
}

func TestEnforcementPolicyTypesGroupBoundarySessionTrustAndPassRole(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	const bucket = "iam-policy-types"
	_, err := root.S3().CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	for _, key := range []string{"read.txt", "write.txt"} {
		_, err = root.S3().PutObject(ctx, &awss3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader(key),
		})
		require.NoError(t, err)
	}
	bucketObjects := "arn:aws:s3:::" + bucket + "/*"

	// Group policy allow.
	_, err = root.IAM().CreateGroup(ctx, &awsiam.CreateGroupInput{GroupName: aws.String("readers")})
	require.NoError(t, err)
	_, err = root.IAM().PutGroupPolicy(ctx, &awsiam.PutGroupPolicyInput{
		GroupName: aws.String("readers"), PolicyName: aws.String("read-objects"),
		PolicyDocument: aws.String(allowPolicy("s3:GetObject", bucketObjects)),
	})
	require.NoError(t, err)
	_, groupCreds := hardEnv.createUser(t, "group-member")
	_, err = root.IAM().AddUserToGroup(ctx, &awsiam.AddUserToGroupInput{
		GroupName: aws.String("readers"), UserName: aws.String("group-member"),
	})
	require.NoError(t, err)
	_, err = hardEnv.clients(t, groupCreds).S3().GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("read.txt"),
	})
	require.NoError(t, err)

	// Permissions boundary ceiling: identity allow is capped by the boundary.
	boundaryOut, err := root.IAM().CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("BoundaryAllowPut"),
		PolicyDocument: aws.String(allowPolicy("s3:PutObject", bucketObjects)),
	})
	require.NoError(t, err)
	boundaryARN := aws.ToString(boundaryOut.Policy.Arn)
	_, err = root.IAM().CreateUser(ctx, &awsiam.CreateUserInput{
		UserName: aws.String("boundary-user"), PermissionsBoundary: aws.String(boundaryARN),
	})
	require.NoError(t, err)
	hardEnv.putUserPolicies(t, "boundary-user", inline("allow-all-s3", allowPolicy("s3:*", "*")))
	boundaryKey, err := root.IAM().CreateAccessKey(ctx, &awsiam.CreateAccessKeyInput{UserName: aws.String("boundary-user")})
	require.NoError(t, err)
	boundaryCreds := testCreds{
		AccessKeyID:     aws.ToString(boundaryKey.AccessKey.AccessKeyId),
		SecretAccessKey: aws.ToString(boundaryKey.AccessKey.SecretAccessKey),
	}
	_, err = hardEnv.clients(t, boundaryCreds).S3().GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("read.txt"),
	})
	requireAPIError(t, err, 403, "AccessDenied", "permissions boundary", "s3:GetObject")
	_, err = hardEnv.clients(t, boundaryCreds).S3().PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("write.txt"), Body: strings.NewReader("new"),
	})
	require.NoError(t, err)

	// STS trust policy, role policy, and session policy ceiling.
	trustRoot := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"sts:AssumeRole"}]}`
	_, err = root.IAM().CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName: aws.String("session-role"), AssumeRolePolicyDocument: aws.String(trustRoot),
	})
	require.NoError(t, err)
	_, err = root.IAM().PutRolePolicy(ctx, &awsiam.PutRolePolicyInput{
		RoleName: aws.String("session-role"), PolicyName: aws.String("all-s3"),
		PolicyDocument: aws.String(allowPolicy("s3:*", "*")),
	})
	require.NoError(t, err)
	roleARN := "arn:aws:iam::000000000000:role/session-role"
	assumeOut, err := root.STS().AssumeRole(ctx, &awssts.AssumeRoleInput{
		RoleArn: aws.String(roleARN), RoleSessionName: aws.String("limited-session"),
		Policy: aws.String(allowPolicy("s3:GetObject", bucketObjects)),
	})
	require.NoError(t, err)
	sessionCreds := testCreds{
		AccessKeyID:     aws.ToString(assumeOut.Credentials.AccessKeyId),
		SecretAccessKey: aws.ToString(assumeOut.Credentials.SecretAccessKey),
		SessionToken:    aws.ToString(assumeOut.Credentials.SessionToken),
	}
	_, err = hardEnv.clients(t, sessionCreds).S3().GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("read.txt"),
	})
	require.NoError(t, err)
	_, err = hardEnv.clients(t, sessionCreds).S3().PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("write.txt"), Body: strings.NewReader("denied"),
	})
	requireAPIError(t, err, 403, "AccessDenied", "session policy", "s3:PutObject")

	// Trust policy without the caller principal denies AssumeRole.
	trustLambda := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	_, err = root.IAM().CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName: aws.String("lambda-only-role"), AssumeRolePolicyDocument: aws.String(trustLambda),
	})
	require.NoError(t, err)
	_, err = root.STS().AssumeRole(ctx, &awssts.AssumeRoleInput{
		RoleArn: aws.String("arn:aws:iam::000000000000:role/lambda-only-role"), RoleSessionName: aws.String("nope"),
	})
	requireAPIError(t, err, 403, "AccessDenied")

	// Permissionless STS GetCallerIdentity still requires credentials but no grant.
	_, noPolicyCreds := hardEnv.createUser(t, "no-policy-gci")
	_, err = hardEnv.clients(t, noPolicyCreds).STS().GetCallerIdentity(ctx, &awssts.GetCallerIdentityInput{})
	require.NoError(t, err)

	// PassRole: CreateFunction requires lambda:CreateFunction and iam:PassRole.
	_, err = root.IAM().CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName: aws.String("passrole-target"), AssumeRolePolicyDocument: aws.String(trustLambda),
	})
	require.NoError(t, err)
	targetRoleARN := "arn:aws:iam::000000000000:role/passrole-target"
	functionARN := "arn:aws:lambda:us-east-1:000000000000:function:passrole-fn"
	_, lambdaCreds := hardEnv.createUser(t, "lambda-deployer",
		inline("create-function", allowPolicy("lambda:CreateFunction", functionARN)))
	createFn := func(creds testCreds) error {
		_, err := hardEnv.clients(t, creds).Lambda().CreateFunction(ctx, &awslambda.CreateFunctionInput{
			FunctionName: aws.String("passrole-fn"),
			Runtime:      lambdatypes.RuntimeNodejs18x,
			Role:         aws.String(targetRoleARN),
			Handler:      aws.String("index.handler"),
			Code:         &lambdatypes.FunctionCode{ZipFile: []byte("fake-zip")},
		})
		return err
	}
	err = createFn(lambdaCreds)
	requireAPIError(t, err, 403, "AccessDeniedException", "iam:PassRole")

	hardEnv.putUserPolicies(t, "lambda-deployer", inline("pass-role",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:PassRole","Resource":"`+targetRoleARN+
			`","Condition":{"StringEquals":{"iam:PassedToService":"lambda.amazonaws.com"}}}]}`))
	require.NoError(t, createFn(lambdaCreds))
}
