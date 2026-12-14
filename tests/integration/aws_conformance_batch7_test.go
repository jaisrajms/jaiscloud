package integration_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	awseb "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatch7_IAMDuplicateCreatePolicyRejected(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newIAMClient(t)

	firstDoc := `{"Version":"2012-10-17","Statement":[]}`
	secondDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"*","Resource":"*"}]}`
	out, err := c.CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("batch7-dup"),
		PolicyDocument: aws.String(firstDoc),
	})
	require.NoError(t, err)

	_, err = c.CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("batch7-dup"),
		PolicyDocument: aws.String(secondDoc),
	})
	assertAWSError(t, err, "EntityAlreadyExists")

	version, err := c.GetPolicyVersion(ctx, &awsiam.GetPolicyVersionInput{
		PolicyArn: out.Policy.Arn,
		VersionId: aws.String("v1"),
	})
	require.NoError(t, err)
	require.NotNil(t, version.PolicyVersion.Document)
	decoded, err := decodePolicyDocument(*version.PolicyVersion.Document)
	require.NoError(t, err)
	require.Empty(t, decoded["Statement"])
}

func TestBatch7_LambdaReadBackFields(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newLambdaClient(t)

	zipBytes := []byte("batch7-zip")
	sum := sha256.Sum256(zipBytes)
	wantSHA := base64.StdEncoding.EncodeToString(sum[:])

	created, err := c.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("batch7-fn"),
		Runtime:      lambdatypes.RuntimeNodejs20x,
		Role:         aws.String("arn:aws:iam::000000000000:role/lambda-role"),
		Handler:      aws.String("index.handler"),
		Code:         &lambdatypes.FunctionCode{ZipFile: zipBytes},
	})
	require.NoError(t, err)
	assert.Equal(t, wantSHA, aws.ToString(created.CodeSha256))
	assert.Equal(t, lambdatypes.StateActive, created.State)
	assert.Equal(t, lambdatypes.LastUpdateStatusSuccessful, created.LastUpdateStatus)

	cfg, err := c.GetFunctionConfiguration(ctx, &awslambda.GetFunctionConfigurationInput{
		FunctionName: aws.String("batch7-fn"),
	})
	require.NoError(t, err)
	assert.Equal(t, wantSHA, aws.ToString(cfg.CodeSha256))

	// Update returns a non-empty status and settles to Successful.
	updated, err := c.UpdateFunctionConfiguration(ctx, &awslambda.UpdateFunctionConfigurationInput{
		FunctionName: aws.String("batch7-fn"),
		Description:  aws.String("batch7 changed"),
	})
	require.NoError(t, err)
	require.NotEmpty(t, updated.LastUpdateStatus)
	waitFor(t, 3*time.Second, func() bool {
		out, err := c.GetFunctionConfiguration(ctx, &awslambda.GetFunctionConfigurationInput{
			FunctionName: aws.String("batch7-fn"),
		})
		return err == nil && out.LastUpdateStatus == lambdatypes.LastUpdateStatusSuccessful
	})
}

func TestBatch7_LambdaVpcConfigRoundTrip(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	ec2 := newEC2Client(t)
	c := newLambdaClient(t)

	vpc, err := ec2.CreateVpc(ctx, &awsec2.CreateVpcInput{CidrBlock: aws.String("10.77.0.0/16")})
	require.NoError(t, err)
	subnet, err := ec2.CreateSubnet(ctx, &awsec2.CreateSubnetInput{
		VpcId:            vpc.Vpc.VpcId,
		CidrBlock:        aws.String("10.77.1.0/24"),
		AvailabilityZone: aws.String("us-east-1a"),
	})
	require.NoError(t, err)
	sg, err := ec2.CreateSecurityGroup(ctx, &awsec2.CreateSecurityGroupInput{
		GroupName:   aws.String("batch7-sg"),
		Description: aws.String("batch7"),
		VpcId:       vpc.Vpc.VpcId,
	})
	require.NoError(t, err)

	created, err := c.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("batch7-vpc-fn"),
		Runtime:      lambdatypes.RuntimeNodejs20x,
		Role:         aws.String("arn:aws:iam::000000000000:role/lambda-role"),
		Handler:      aws.String("index.handler"),
		Code:         &lambdatypes.FunctionCode{ZipFile: []byte("vpc-zip")},
		VpcConfig: &lambdatypes.VpcConfig{
			SubnetIds:               []string{aws.ToString(subnet.Subnet.SubnetId)},
			SecurityGroupIds:        []string{aws.ToString(sg.GroupId)},
			Ipv6AllowedForDualStack: aws.Bool(true),
		},
	})
	require.NoError(t, err)
	require.NotNil(t, created.VpcConfig)
	assert.Equal(t, aws.ToString(vpc.Vpc.VpcId), aws.ToString(created.VpcConfig.VpcId))
	assert.Equal(t, []string{aws.ToString(subnet.Subnet.SubnetId)}, created.VpcConfig.SubnetIds)
	assert.True(t, aws.ToBool(created.VpcConfig.Ipv6AllowedForDualStack))

	got, err := c.GetFunctionConfiguration(ctx, &awslambda.GetFunctionConfigurationInput{
		FunctionName: aws.String("batch7-vpc-fn"),
	})
	require.NoError(t, err)
	require.NotNil(t, got.VpcConfig)
	assert.Equal(t, aws.ToString(vpc.Vpc.VpcId), aws.ToString(got.VpcConfig.VpcId))
}

func TestBatch7_ESMFullARNNotDoubled(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newLambdaClient(t)
	createTestFunction(t, c, "batch7-esm-fn")

	fullARN := "arn:aws:lambda:us-east-1:000000000000:function:batch7-esm-fn"
	out, err := c.CreateEventSourceMapping(ctx, &awslambda.CreateEventSourceMappingInput{
		FunctionName:   aws.String(fullARN),
		EventSourceArn: aws.String(sqsARN("batch7-esm-queue")),
		Enabled:        aws.Bool(false),
	})
	require.NoError(t, err)
	assert.Equal(t, fullARN, aws.ToString(out.FunctionArn))
	assert.False(t, strings.HasPrefix(aws.ToString(out.FunctionArn), "arn:aws:lambda:us-east-1:000000000000:function:arn:"))
}

func TestBatch7_PermissionQualifierResource(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newLambdaClient(t)
	createTestFunction(t, c, "batch7-perm-fn")

	_, err := c.AddPermission(ctx, &awslambda.AddPermissionInput{
		FunctionName: aws.String("batch7-perm-fn"),
		StatementId:  aws.String("batch7-perm"),
		Action:       aws.String("lambda:InvokeFunction"),
		Principal:    aws.String("sns.amazonaws.com"),
		Qualifier:    aws.String("stable"),
	})
	require.NoError(t, err)

	got, err := c.GetPolicy(ctx, &awslambda.GetPolicyInput{
		FunctionName: aws.String("batch7-perm-fn"),
		Qualifier:    aws.String("stable"),
	})
	require.NoError(t, err)
	var doc struct {
		Statement []struct {
			Resource string `json:"Resource"`
		} `json:"Statement"`
	}
	require.NoError(t, json.Unmarshal([]byte(aws.ToString(got.Policy)), &doc))
	require.Len(t, doc.Statement, 1)
	assert.Equal(t, "arn:aws:lambda:us-east-1:000000000000:function:batch7-perm-fn:stable", doc.Statement[0].Resource)

	_, err = c.GetPolicy(ctx, &awslambda.GetPolicyInput{FunctionName: aws.String("batch7-perm-fn")})
	assertAWSError(t, err, "ResourceNotFoundException")

	_, err = c.RemovePermission(ctx, &awslambda.RemovePermissionInput{
		FunctionName: aws.String("batch7-perm-fn"),
		StatementId:  aws.String("batch7-perm"),
		Qualifier:    aws.String("stable"),
	})
	require.NoError(t, err)
}

func TestBatch7_EventBridgeCreateTags(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newEventBridgeClient(t)

	put, err := c.PutRule(ctx, &awseb.PutRuleInput{
		Name:         aws.String("batch7-rule"),
		EventPattern: aws.String(`{"source":["batch7"]}`),
		Tags:         []ebtypes.Tag{{Key: aws.String("team"), Value: aws.String("a")}},
	})
	require.NoError(t, err)
	tags, err := c.ListTagsForResource(ctx, &awseb.ListTagsForResourceInput{ResourceARN: put.RuleArn})
	require.NoError(t, err)
	require.Len(t, tags.Tags, 1)
	assert.Equal(t, "team", aws.ToString(tags.Tags[0].Key))

	// PutRule on an existing rule leaves its tags alone.
	_, err = c.PutRule(ctx, &awseb.PutRuleInput{
		Name:         aws.String("batch7-rule"),
		EventPattern: aws.String(`{"source":["batch7"]}`),
		Tags:         []ebtypes.Tag{{Key: aws.String("team"), Value: aws.String("b")}},
	})
	require.NoError(t, err)
	tags, err = c.ListTagsForResource(ctx, &awseb.ListTagsForResourceInput{ResourceARN: put.RuleArn})
	require.NoError(t, err)
	require.Len(t, tags.Tags, 1)
	assert.Equal(t, "a", aws.ToString(tags.Tags[0].Value))

	bus, err := c.CreateEventBus(ctx, &awseb.CreateEventBusInput{
		Name: aws.String("batch7-bus"),
		Tags: []ebtypes.Tag{{Key: aws.String("bus"), Value: aws.String("yes")}},
	})
	require.NoError(t, err)
	tags, err = c.ListTagsForResource(ctx, &awseb.ListTagsForResourceInput{ResourceARN: bus.EventBusArn})
	require.NoError(t, err)
	require.Len(t, tags.Tags, 1)
	assert.Equal(t, "bus", aws.ToString(tags.Tags[0].Key))
}

func decodePolicyDocument(doc string) (map[string]any, error) {
	var out map[string]any
	err := json.Unmarshal([]byte(doc), &out)
	return out, err
}
