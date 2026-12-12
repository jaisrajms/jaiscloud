package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsaccount "github.com/aws/aws-sdk-go-v2/service/account"
	accounttypes "github.com/aws/aws-sdk-go-v2/service/account/types"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	kmstypes "github.com/aws/aws-sdk-go-v2/service/kms/types"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awss3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func postReset(t *testing.T, query string) *http.Response {
	t.Helper()
	resp, err := http.Post(jaiscloudEndpoint+"/_jaiscloud/reset?"+query, "application/json", nil)
	require.NoError(t, err)
	return resp
}

func TestKMS_AWSManagedAliasesAndKeys(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newKMSClient(t)

	expected := []string{
		"alias/aws/rds", "alias/aws/backup", "alias/aws/s3", "alias/aws/sqs",
		"alias/aws/sns", "alias/aws/ssm", "alias/aws/secretsmanager",
		"alias/aws/dynamodb", "alias/aws/ebs", "alias/aws/lambda",
	}
	out, err := c.ListAliases(ctx, &awskms.ListAliasesInput{})
	require.NoError(t, err)
	got := map[string]bool{}
	for _, a := range out.Aliases {
		got[aws.ToString(a.AliasName)] = true
	}
	for _, name := range expected {
		assert.True(t, got[name], "missing AWS-managed alias %s", name)
		desc, err := c.DescribeKey(ctx, &awskms.DescribeKeyInput{KeyId: aws.String(name)})
		require.NoError(t, err)
		assert.Equal(t, kmstypes.KeyManagerTypeAws, desc.KeyMetadata.KeyManager)
		assert.Equal(t, kmstypes.KeyStateEnabled, desc.KeyMetadata.KeyState)
		assert.True(t, desc.KeyMetadata.Enabled)
		rot, err := c.GetKeyRotationStatus(ctx, &awskms.GetKeyRotationStatusInput{KeyId: aws.String(name)})
		require.NoError(t, err)
		assert.True(t, rot.KeyRotationEnabled, "%s must report rotation enabled", name)
	}

	// A reset must recreate them idempotently, not duplicate keys.
	before, err := c.ListAliases(ctx, &awskms.ListAliasesInput{})
	require.NoError(t, err)
	resp := postReset(t, "")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp.Body.Close()
	after, err := c.ListAliases(ctx, &awskms.ListAliasesInput{})
	require.NoError(t, err)
	assert.Equal(t, len(before.Aliases), len(after.Aliases))
}

func TestKMS_AWSManagedKeysAreImmutable(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newKMSClient(t)

	desc, err := c.DescribeKey(ctx, &awskms.DescribeKeyInput{KeyId: aws.String("alias/aws/s3")})
	require.NoError(t, err)
	keyID := aws.ToString(desc.KeyMetadata.KeyId)

	_, err = c.DisableKey(ctx, &awskms.DisableKeyInput{KeyId: aws.String(keyID)})
	assertAWSError(t, err, "AccessDeniedException")
	_, err = c.PutKeyPolicy(ctx, &awskms.PutKeyPolicyInput{
		KeyId:      aws.String(keyID),
		PolicyName: aws.String("default"),
		Policy:     aws.String(`{"Version":"2012-10-17","Statement":[]}`),
	})
	assertAWSError(t, err, "AccessDeniedException")
	_, err = c.DeleteAlias(ctx, &awskms.DeleteAliasInput{AliasName: aws.String("alias/aws/s3")})
	assertAWSError(t, err, "AccessDeniedException")
}

func TestKMS_KeyStateConverges(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newKMSClient(t)

	created, err := c.CreateKey(ctx, &awskms.CreateKeyInput{Description: aws.String("state-probe")})
	require.NoError(t, err)
	keyID := aws.ToString(created.KeyMetadata.KeyId)

	waitFor(t, 3*time.Second, func() bool {
		out, err := c.DescribeKey(ctx, &awskms.DescribeKeyInput{KeyId: aws.String(keyID)})
		return err == nil && out.KeyMetadata.KeyState == kmstypes.KeyStateEnabled
	})

	_, err = c.PutKeyPolicy(ctx, &awskms.PutKeyPolicyInput{
		KeyId:      aws.String(keyID),
		PolicyName: aws.String("default"),
		Policy:     aws.String(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:*","Resource":"*"}]}`),
	})
	require.NoError(t, err)
	waitFor(t, 3*time.Second, func() bool {
		out, err := c.DescribeKey(ctx, &awskms.DescribeKeyInput{KeyId: aws.String(keyID)})
		return err == nil && out.KeyMetadata.KeyState == kmstypes.KeyStateEnabled
	})

	_, err = c.DisableKey(ctx, &awskms.DisableKeyInput{KeyId: aws.String(keyID)})
	require.NoError(t, err)
	waitFor(t, 3*time.Second, func() bool {
		out, err := c.DescribeKey(ctx, &awskms.DescribeKeyInput{KeyId: aws.String(keyID)})
		return err == nil && out.KeyMetadata.KeyState == kmstypes.KeyStateDisabled
	})
	_, err = c.EnableKey(ctx, &awskms.EnableKeyInput{KeyId: aws.String(keyID)})
	require.NoError(t, err)
	waitFor(t, 3*time.Second, func() bool {
		out, err := c.DescribeKey(ctx, &awskms.DescribeKeyInput{KeyId: aws.String(keyID)})
		return err == nil && out.KeyMetadata.KeyState == kmstypes.KeyStateEnabled
	})
}

func TestIAM_AWSManagedPolicyCatalog(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newIAMClient(t)

	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	_, err := c.CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName:                 aws.String("managed-role"),
		AssumeRolePolicyDocument: aws.String(trust),
		Tags: []iamtypes.Tag{
			{Key: aws.String("env"), Value: aws.String("prod")},
			{Key: aws.String("team"), Value: aws.String("platform")},
		},
		MaxSessionDuration: aws.Int32(7200),
	})
	require.NoError(t, err)

	policyARN := "arn:aws:iam::aws:policy/AdministratorAccess"
	pol, err := c.GetPolicy(ctx, &awsiam.GetPolicyInput{PolicyArn: aws.String(policyARN)})
	require.NoError(t, err)
	assert.Equal(t, policyARN, aws.ToString(pol.Policy.Arn))
	assert.Equal(t, "v1", aws.ToString(pol.Policy.DefaultVersionId))
	assert.Equal(t, int32(0), aws.ToInt32(pol.Policy.AttachmentCount))

	_, err = c.AttachRolePolicy(ctx, &awsiam.AttachRolePolicyInput{
		RoleName:  aws.String("managed-role"),
		PolicyArn: aws.String(policyARN),
	})
	require.NoError(t, err)
	// Idempotent: attaching twice must not double-count.
	_, err = c.AttachRolePolicy(ctx, &awsiam.AttachRolePolicyInput{
		RoleName:  aws.String("managed-role"),
		PolicyArn: aws.String(policyARN),
	})
	require.NoError(t, err)

	attached, err := c.ListAttachedRolePolicies(ctx, &awsiam.ListAttachedRolePoliciesInput{RoleName: aws.String("managed-role")})
	require.NoError(t, err)
	require.Len(t, attached.AttachedPolicies, 1)
	assert.Equal(t, policyARN, aws.ToString(attached.AttachedPolicies[0].PolicyArn))

	pol, err = c.GetPolicy(ctx, &awsiam.GetPolicyInput{PolicyArn: aws.String(policyARN)})
	require.NoError(t, err)
	assert.Equal(t, int32(1), aws.ToInt32(pol.Policy.AttachmentCount))

	awsScope, err := c.ListPolicies(ctx, &awsiam.ListPoliciesInput{Scope: iamtypes.PolicyScopeTypeAws})
	require.NoError(t, err)
	assert.GreaterOrEqual(t, len(awsScope.Policies), 20)
	localScope, err := c.ListPolicies(ctx, &awsiam.ListPoliciesInput{Scope: iamtypes.PolicyScopeTypeLocal})
	require.NoError(t, err)
	assert.Empty(t, localScope.Policies)

	role, err := c.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String("managed-role")})
	require.NoError(t, err)
	assert.Len(t, role.Role.Tags, 2)
	assert.Equal(t, int32(7200), aws.ToInt32(role.Role.MaxSessionDuration))

	roles, err := c.ListRoles(ctx, &awsiam.ListRolesInput{})
	require.NoError(t, err)
	require.NotEmpty(t, roles.Roles)
	for _, r := range roles.Roles {
		assert.Empty(t, r.Tags, "ListRoles must not return tags (AWS returns a subset)")
	}

	_, err = c.CreateUser(ctx, &awsiam.CreateUserInput{
		UserName: aws.String("tagged-user"),
		Tags:     []iamtypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
	user, err := c.GetUser(ctx, &awsiam.GetUserInput{UserName: aws.String("tagged-user")})
	require.NoError(t, err)
	assert.Len(t, user.User.Tags, 1)
	users, err := c.ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)
	require.NotEmpty(t, users.Users)
	for _, u := range users.Users {
		assert.Empty(t, u.Tags, "ListUsers must not return tags")
	}
}

func TestEC2_DefaultNetwork(t *testing.T) {
	resetState(t)

	cases := []struct {
		region    string
		zoneCount int
	}{
		{"us-east-1", 6},
		{"us-west-2", 4},
		{"eu-west-1", 3},
	}
	for _, tc := range cases {
		t.Run(tc.region, func(t *testing.T) {
			ctx := context.Background()
			c := newEC2ClientInRegion(t, tc.region)

			vpcs, err := c.DescribeVpcs(ctx, &awsec2.DescribeVpcsInput{})
			require.NoError(t, err)
			var def *ec2types.Vpc
			for i := range vpcs.Vpcs {
				if aws.ToBool(vpcs.Vpcs[i].IsDefault) {
					def = &vpcs.Vpcs[i]
					break
				}
			}
			require.NotNil(t, def, "default VPC must exist in %s", tc.region)
			assert.Equal(t, "172.31.0.0/16", aws.ToString(def.CidrBlock))
			assert.Equal(t, "000000000000", aws.ToString(def.OwnerId))

			subnets, err := c.DescribeSubnets(ctx, &awsec2.DescribeSubnetsInput{
				Filters: []ec2types.Filter{{Name: aws.String("vpc-id"), Values: []string{aws.ToString(def.VpcId)}}},
			})
			require.NoError(t, err)
			require.Len(t, subnets.Subnets, tc.zoneCount)
			zones := map[string]bool{}
			cidrs := map[string]bool{}
			for _, sn := range subnets.Subnets {
				az := aws.ToString(sn.AvailabilityZone)
				assert.True(t, strings.HasPrefix(az, tc.region), "zone %s must belong to %s", az, tc.region)
				assert.True(t, aws.ToBool(sn.DefaultForAz))
				assert.Equal(t, "000000000000", aws.ToString(sn.OwnerId))
				zones[az] = true
				cidrs[aws.ToString(sn.CidrBlock)] = true
			}
			assert.Len(t, zones, tc.zoneCount)
			assert.Len(t, cidrs, tc.zoneCount)

			groups, err := c.DescribeSecurityGroups(ctx, &awsec2.DescribeSecurityGroupsInput{
				Filters: []ec2types.Filter{{Name: aws.String("vpc-id"), Values: []string{aws.ToString(def.VpcId)}}},
			})
			require.NoError(t, err)
			require.NotEmpty(t, groups.SecurityGroups)
			var defSG *ec2types.SecurityGroup
			for i := range groups.SecurityGroups {
				if aws.ToString(groups.SecurityGroups[i].GroupName) == "default" {
					defSG = &groups.SecurityGroups[i]
					break
				}
			}
			require.NotNil(t, defSG, "default security group must exist")
			assert.Equal(t, "default VPC security group", aws.ToString(defSG.Description))
			require.NotEmpty(t, defSG.IpPermissionsEgress)
			require.NotEmpty(t, defSG.IpPermissions)
			require.NotEmpty(t, defSG.IpPermissions[0].UserIdGroupPairs)
		})
	}
}

func TestEC2_CreateSubnetCIDRValidation(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newEC2Client(t)

	vpc, err := c.CreateVpc(ctx, &awsec2.CreateVpcInput{CidrBlock: aws.String("10.0.0.0/16")})
	require.NoError(t, err)
	vpcID := aws.ToString(vpc.Vpc.VpcId)

	_, err = c.CreateSubnet(ctx, &awsec2.CreateSubnetInput{
		VpcId:            aws.String(vpcID),
		CidrBlock:        aws.String("10.0.1.0/24"),
		AvailabilityZone: aws.String("us-east-1a"),
	})
	require.NoError(t, err)

	_, err = c.CreateSubnet(ctx, &awsec2.CreateSubnetInput{
		VpcId:            aws.String(vpcID),
		CidrBlock:        aws.String("10.0.1.0/24"),
		AvailabilityZone: aws.String("us-east-1b"),
	})
	assertAWSError(t, err, "InvalidSubnet.Conflict")

	_, err = c.CreateSubnet(ctx, &awsec2.CreateSubnetInput{
		VpcId:            aws.String(vpcID),
		CidrBlock:        aws.String("10.0.1.128/25"),
		AvailabilityZone: aws.String("us-east-1c"),
	})
	assertAWSError(t, err, "InvalidSubnet.Conflict")

	_, err = c.CreateSubnet(ctx, &awsec2.CreateSubnetInput{
		VpcId:            aws.String(vpcID),
		CidrBlock:        aws.String("192.168.1.0/24"),
		AvailabilityZone: aws.String("us-east-1a"),
	})
	assertAWSError(t, err, "InvalidSubnet.Range")

	_, err = c.CreateSubnet(ctx, &awsec2.CreateSubnetInput{
		VpcId:            aws.String(vpcID),
		CidrBlock:        aws.String("10.0.3.0/24"),
		AvailabilityZone: aws.String("eu-west-1a"),
	})
	assertAWSError(t, err, "InvalidParameterValue")
}

func TestAccount_ListRegions(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newAccountClient(t)

	all, err := c.ListRegions(ctx, nil)
	require.NoError(t, err)
	require.NotEmpty(t, all.Regions)
	found := false
	for _, r := range all.Regions {
		if aws.ToString(r.RegionName) == "us-east-1" {
			found = true
			assert.Equal(t, "ENABLED", string(r.RegionOptStatus))
		}
	}
	assert.True(t, found, "list must include us-east-1")

	first, err := c.ListRegions(ctx, &awsaccount.ListRegionsInput{MaxResults: aws.Int32(2)})
	require.NoError(t, err)
	assert.Len(t, first.Regions, 2)
	require.NotNil(t, first.NextToken)
	second, err := c.ListRegions(ctx, &awsaccount.ListRegionsInput{MaxResults: aws.Int32(2), NextToken: first.NextToken})
	require.NoError(t, err)
	assert.Len(t, second.Regions, 2)
	assert.NotEqual(t, aws.ToString(first.Regions[0].RegionName), aws.ToString(second.Regions[0].RegionName))

	filtered, err := c.ListRegions(ctx, &awsaccount.ListRegionsInput{
		RegionOptStatusContains: []accounttypes.RegionOptStatus{accounttypes.RegionOptStatusDisabled},
	})
	require.NoError(t, err)
	assert.Empty(t, filtered.Regions)
}

func TestAdmin_ServiceReset(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	sqsC := newSQSClient(t)
	snsC := newSNSClient(t)
	kmsC := newKMSClient(t)

	_, err := sqsC.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("reset-queue")})
	require.NoError(t, err)
	topic, err := snsC.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("reset-topic")})
	require.NoError(t, err)

	resp := postReset(t, "service=sqs")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp.Body.Close()

	_, err = sqsC.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("reset-queue")})
	require.Error(t, err, "SQS queue must be gone after service reset")
	_, err = snsC.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: topic.TopicArn})
	require.NoError(t, err, "SNS topic must survive an SQS reset")

	resp = postReset(t, "service=kms")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp.Body.Close()
	aliases, err := kmsC.ListAliases(ctx, &awskms.ListAliasesInput{})
	require.NoError(t, err)
	assert.NotEmpty(t, aliases.Aliases, "KMS defaults must be re-seeded")

	resp = postReset(t, "service=bogus")
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	resp.Body.Close()
}

func TestSQS_QueryProtocolTags(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newSQSClient(t)
	queueURL := "http://localhost:4566/000000000000/query-tags"

	form := url.Values{
		"Action":      {"CreateQueue"},
		"QueueName":   {"query-tags"},
		"Tag.1.Key":   {"alpha"},
		"Tag.1.Value": {"one"},
		"Version":     {"2012-11-05"},
	}
	callSQSQuery(t, form)
	tags, err := c.ListQueueTags(ctx, &sqs.ListQueueTagsInput{QueueUrl: aws.String(queueURL)})
	require.NoError(t, err)
	assert.Equal(t, "one", tags.Tags["alpha"])

	form = url.Values{
		"Action":      {"TagQueue"},
		"QueueUrl":    {queueURL},
		"Tag.1.Key":   {"beta"},
		"Tag.1.Value": {"two"},
		"Version":     {"2012-11-05"},
	}
	callSQSQuery(t, form)
	tags, err = c.ListQueueTags(ctx, &sqs.ListQueueTagsInput{QueueUrl: aws.String(queueURL)})
	require.NoError(t, err)
	assert.Equal(t, "two", tags.Tags["beta"])

	form = url.Values{
		"Action":   {"UntagQueue"},
		"QueueUrl": {queueURL},
		"TagKey.1": {"alpha"},
		"Version":  {"2012-11-05"},
	}
	callSQSQuery(t, form)
	tags, err = c.ListQueueTags(ctx, &sqs.ListQueueTagsInput{QueueUrl: aws.String(queueURL)})
	require.NoError(t, err)
	_, exists := tags.Tags["alpha"]
	assert.False(t, exists)
}

func callSQSQuery(t *testing.T, form url.Values) string {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, jaiscloudEndpoint+"/", strings.NewReader(form.Encode()))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/sqs/aws4_request, SignedHeaders=host;x-amz-date, Signature=deadbeef")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	require.Less(t, resp.StatusCode, 300, "query request failed: %s", string(body))
	return string(body)
}

func TestSQS_GetQueueAttributes_HonorsAttributeNames(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newSQSClient(t)
	q, err := c.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("attrs-queue")})
	require.NoError(t, err)

	empty, err := c.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: q.QueueUrl})
	require.NoError(t, err)
	assert.Empty(t, empty.Attributes, "AWS returns empty results when AttributeNames is omitted")

	one, err := c.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       q.QueueUrl,
		AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn},
	})
	require.NoError(t, err)
	assert.Len(t, one.Attributes, 1)
	assert.Contains(t, one.Attributes, "QueueArn")

	all, err := c.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       q.QueueUrl,
		AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameAll},
	})
	require.NoError(t, err)
	assert.GreaterOrEqual(t, len(all.Attributes), 10)

	_, err = c.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       q.QueueUrl,
		AttributeNames: []sqstypes.QueueAttributeName{"Bogus"},
	})
	assertAWSError(t, err, "InvalidAttributeName")
}

func TestSQS_DLQAttributesRoundTrip(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newSQSClient(t)

	dlq, err := c.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("batch2-dlq")})
	require.NoError(t, err)
	dlqArn, err := c.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       dlq.QueueUrl,
		AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn},
	})
	require.NoError(t, err)

	set := map[string]string{
		"VisibilityTimeout":             "45",
		"DelaySeconds":                  "10",
		"MaximumMessageSize":            "262144",
		"MessageRetentionPeriod":        "1209600",
		"ReceiveMessageWaitTimeSeconds": "5",
		"Policy":                        `{"Version":"2012-10-17","Statement":[]}`,
		"RedriveAllowPolicy":            `{"redrivePermission":"denyAll"}`,
		"KmsMasterKeyId":                "alias/aws/sqs",
		"KmsDataKeyReusePeriodSeconds":  "600",
		"SqsManagedSseEnabled":          "false",
	}
	for k, v := range set {
		_, err := c.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{
			QueueUrl:   dlq.QueueUrl,
			Attributes: map[string]string{k: v},
		})
		require.NoError(t, err)
	}
	read, err := c.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       dlq.QueueUrl,
		AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameAll},
	})
	require.NoError(t, err)
	for k, v := range set {
		assert.Equal(t, v, read.Attributes[k], "attribute %s changed between set and read-back", k)
	}

	// A source queue pointing at the DLQ and a message that exceeds the
	// receive count must still leave the DLQ's attributes readable.
	src, err := c.CreateQueue(ctx, &sqs.CreateQueueInput{
		QueueName: aws.String("batch2-src"),
		Attributes: map[string]string{
			"RedrivePolicy": fmt.Sprintf(`{"deadLetterTargetArn":%q,"maxReceiveCount":"1"}`, dlqArn.Attributes["QueueArn"]),
		},
	})
	require.NoError(t, err)
	_, err = c.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: src.QueueUrl, MessageBody: aws.String("poison")})
	require.NoError(t, err)
	for i := 0; i < 2; i++ {
		_, err = c.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: src.QueueUrl, MaxNumberOfMessages: 1})
		require.NoError(t, err)
	}
	read, err = c.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       dlq.QueueUrl,
		AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameAll},
	})
	require.NoError(t, err)
	for k, v := range set {
		assert.Equal(t, v, read.Attributes[k], "attribute %s changed after DLQ delivery", k)
	}
}

func TestSNS_TopicAttributesRoundTrip(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newSNSClient(t)

	attrs := map[string]string{
		"KmsMasterKeyId": "alias/aws/sns",
		"DeliveryPolicy": `{"http":{"defaultHealthyRetryPolicy":{"numRetries":5}}}`,
		"Policy":         `{"Version":"2012-10-17","Statement":[]}`,
		"DisplayName":    "batch-two",
	}
	topic, err := c.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("batch2-topic"), Attributes: attrs})
	require.NoError(t, err)
	got, err := c.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: topic.TopicArn})
	require.NoError(t, err)
	for k, v := range attrs {
		assert.Equal(t, v, got.Attributes[k], "topic attribute %s", k)
	}

	updated := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"sns:Publish","Resource":"*"}]}`
	_, err = c.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
		TopicArn:       topic.TopicArn,
		AttributeName:  aws.String("Policy"),
		AttributeValue: aws.String(updated),
	})
	require.NoError(t, err)
	got, err = c.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: topic.TopicArn})
	require.NoError(t, err)
	assert.Equal(t, updated, got.Attributes["Policy"])
}

func TestS3_BucketConfigurationOperations(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newS3Client(t)
	bucket := "batch2-config-bucket"
	_, err := c.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	accel, err := c.GetBucketAccelerateConfiguration(ctx, &awss3.GetBucketAccelerateConfigurationInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	assert.Equal(t, awss3types.BucketAccelerateStatusSuspended, accel.Status)
	_, err = c.PutBucketAccelerateConfiguration(ctx, &awss3.PutBucketAccelerateConfigurationInput{
		Bucket: aws.String(bucket),
		AccelerateConfiguration: &awss3types.AccelerateConfiguration{
			Status: awss3types.BucketAccelerateStatusEnabled,
		},
	})
	require.NoError(t, err)
	accel, err = c.GetBucketAccelerateConfiguration(ctx, &awss3.GetBucketAccelerateConfigurationInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	assert.Equal(t, awss3types.BucketAccelerateStatusEnabled, accel.Status)

	payment, err := c.GetBucketRequestPayment(ctx, &awss3.GetBucketRequestPaymentInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	assert.Equal(t, awss3types.PayerBucketOwner, payment.Payer)
	_, err = c.PutBucketRequestPayment(ctx, &awss3.PutBucketRequestPaymentInput{
		Bucket:                      aws.String(bucket),
		RequestPaymentConfiguration: &awss3types.RequestPaymentConfiguration{Payer: awss3types.PayerRequester},
	})
	require.NoError(t, err)
	payment, err = c.GetBucketRequestPayment(ctx, &awss3.GetBucketRequestPaymentInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	assert.Equal(t, awss3types.PayerRequester, payment.Payer)

	_, err = c.GetPublicAccessBlock(ctx, &awss3.GetPublicAccessBlockInput{Bucket: aws.String(bucket)})
	assertAWSError(t, err, "NoSuchPublicAccessBlockConfiguration")
	_, err = c.PutPublicAccessBlock(ctx, &awss3.PutPublicAccessBlockInput{
		Bucket: aws.String(bucket),
		PublicAccessBlockConfiguration: &awss3types.PublicAccessBlockConfiguration{
			BlockPublicAcls:       aws.Bool(true),
			IgnorePublicAcls:      aws.Bool(true),
			BlockPublicPolicy:     aws.Bool(false),
			RestrictPublicBuckets: aws.Bool(false),
		},
	})
	require.NoError(t, err)
	pab, err := c.GetPublicAccessBlock(ctx, &awss3.GetPublicAccessBlockInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	assert.True(t, aws.ToBool(pab.PublicAccessBlockConfiguration.BlockPublicAcls))
	_, err = c.DeletePublicAccessBlock(ctx, &awss3.DeletePublicAccessBlockInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	_, err = c.HeadBucket(ctx, &awss3.HeadBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err, "DeletePublicAccessBlock must not delete the bucket")

	// There is no DeleteBucketLogging API; DELETE ?logging must not fall
	// through to DeleteBucket.
	delReq, err := http.NewRequest(http.MethodDelete, jaiscloudEndpoint+"/"+bucket+"?logging", nil)
	require.NoError(t, err)
	delReq.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=deadbeef")
	delResp, err := http.DefaultClient.Do(delReq)
	require.NoError(t, err)
	defer delResp.Body.Close()
	assert.Equal(t, http.StatusNotImplemented, delResp.StatusCode)
	_, err = c.HeadBucket(ctx, &awss3.HeadBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err, "DELETE ?logging must not delete the bucket")

	_, err = c.GetBucketPolicyStatus(ctx, &awss3.GetBucketPolicyStatusInput{Bucket: aws.String(bucket)})
	assertAWSError(t, err, "NotImplemented")
	_, err = c.HeadBucket(ctx, &awss3.HeadBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err, "a NotImplemented operation must not delete the bucket")
}

func TestAWSConformanceBatch2_CLI(t *testing.T) {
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

	var aliases struct {
		Aliases []struct {
			AliasName string `json:"AliasName"`
		} `json:"Aliases"`
	}
	require.NoError(t, json.Unmarshal(run("kms", "list-aliases", "--output", "json"), &aliases))
	assert.NotEmpty(t, aliases.Aliases)

	var policy struct {
		Policy struct {
			Arn string `json:"Arn"`
		} `json:"Policy"`
	}
	require.NoError(t, json.Unmarshal(run("iam", "get-policy", "--policy-arn", "arn:aws:iam::aws:policy/AdministratorAccess", "--output", "json"), &policy))
	assert.Equal(t, "arn:aws:iam::aws:policy/AdministratorAccess", policy.Policy.Arn)

	var regions struct {
		Regions []struct {
			RegionName string `json:"RegionName"`
		} `json:"Regions"`
	}
	require.NoError(t, json.Unmarshal(run("account", "list-regions", "--region", "us-east-1", "--output", "json"), &regions))
	assert.NotEmpty(t, regions.Regions)

	var subnets struct {
		Subnets []struct {
			AvailabilityZone string `json:"AvailabilityZone"`
		} `json:"Subnets"`
	}
	require.NoError(t, json.Unmarshal(run("ec2", "describe-subnets", "--output", "json"), &subnets))
	for _, sn := range subnets.Subnets {
		assert.True(t, strings.HasPrefix(sn.AvailabilityZone, "us-east-1"))
	}
}

func TestKMS_AliasScopingByRegion(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	east := newKMSClientInRegion(t, "us-east-1")
	west := newKMSClientInRegion(t, "us-west-2")

	eastAliases, err := east.ListAliases(ctx, &awskms.ListAliasesInput{})
	require.NoError(t, err)
	westAliases, err := west.ListAliases(ctx, &awskms.ListAliasesInput{})
	require.NoError(t, err)
	require.NotEmpty(t, eastAliases.Aliases)
	require.NotEmpty(t, westAliases.Aliases)

	eastTarget := ""
	westTarget := ""
	for _, a := range eastAliases.Aliases {
		if aws.ToString(a.AliasName) == "alias/aws/s3" {
			eastTarget = aws.ToString(a.TargetKeyId)
		}
	}
	for _, a := range westAliases.Aliases {
		if aws.ToString(a.AliasName) == "alias/aws/s3" {
			westTarget = aws.ToString(a.TargetKeyId)
		}
	}
	require.NotEmpty(t, eastTarget)
	require.NotEmpty(t, westTarget)
	assert.NotEqual(t, eastTarget, westTarget, "the same alias must resolve to a different key per region")

	eastKeys, err := east.ListKeys(ctx, &awskms.ListKeysInput{})
	require.NoError(t, err)
	westKeys, err := west.ListKeys(ctx, &awskms.ListKeysInput{})
	require.NoError(t, err)
	eastIDs := map[string]bool{}
	for _, k := range eastKeys.Keys {
		eastIDs[aws.ToString(k.KeyId)] = true
	}
	for _, k := range westKeys.Keys {
		assert.False(t, eastIDs[aws.ToString(k.KeyId)], "ListKeys must be region-scoped")
	}
}

func TestIAM_FullManagedPolicyCatalog(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newIAMClient(t)

	for _, arn := range []string{
		"arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore",
		"arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole",
		"arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess",
	} {
		pol, err := c.GetPolicy(ctx, &awsiam.GetPolicyInput{PolicyArn: aws.String(arn)})
		require.NoError(t, err, arn)
		assert.Equal(t, arn, aws.ToString(pol.Policy.Arn))
		assert.NotEmpty(t, aws.ToString(pol.Policy.DefaultVersionId))
	}

	all, err := c.ListPolicies(ctx, &awsiam.ListPoliciesInput{Scope: iamtypes.PolicyScopeTypeAws, MaxItems: aws.Int32(1000)})
	require.NoError(t, err)
	assert.GreaterOrEqual(t, len(all.Policies), 1000, "the catalog should be the published AWS set, not a curated subset")
	assert.True(t, all.IsTruncated)
}

func TestEC2_DefaultNetworkExtras(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newEC2ClientInRegion(t, "us-west-2")

	zones, err := c.DescribeAvailabilityZones(ctx, &awsec2.DescribeAvailabilityZonesInput{})
	require.NoError(t, err)
	require.Len(t, zones.AvailabilityZones, 4)
	for _, z := range zones.AvailabilityZones {
		assert.Equal(t, "us-west-2", aws.ToString(z.RegionName))
		assert.Equal(t, ec2types.AvailabilityZoneStateAvailable, z.State)
	}

	igws, err := c.DescribeInternetGateways(ctx, &awsec2.DescribeInternetGatewaysInput{})
	require.NoError(t, err)
	require.NotEmpty(t, igws.InternetGateways)
	require.NotEmpty(t, igws.InternetGateways[0].Attachments)

	rts, err := c.DescribeRouteTables(ctx, &awsec2.DescribeRouteTablesInput{})
	require.NoError(t, err)
	require.NotEmpty(t, rts.RouteTables)
	foundDefaultRoute := false
	for _, rt := range rts.RouteTables {
		for _, route := range rt.Routes {
			if aws.ToString(route.DestinationCidrBlock) == "0.0.0.0/0" {
				foundDefaultRoute = true
			}
		}
	}
	assert.True(t, foundDefaultRoute, "default VPC must have an internet route")
}

func TestAccount_ListRegionsValidation(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newAccountClient(t)

	_, err := c.ListRegions(ctx, &awsaccount.ListRegionsInput{MaxResults: aws.Int32(51)})
	assertAWSError(t, err, "ValidationException")
	_, err = c.ListRegions(ctx, &awsaccount.ListRegionsInput{
		RegionOptStatusContains: []accounttypes.RegionOptStatus{"BOGUS"},
	})
	assertAWSError(t, err, "ValidationException")
}

func TestS3_RemainingBucketConfigurationsAndRestore(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newS3Client(t)
	bucket := "batch2-remaining-config"
	_, err := c.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	_, err = c.PutBucketAnalyticsConfiguration(ctx, &awss3.PutBucketAnalyticsConfigurationInput{
		Bucket: aws.String(bucket),
		Id:     aws.String("a1"),
		AnalyticsConfiguration: &awss3types.AnalyticsConfiguration{
			Id: aws.String("a1"),
			StorageClassAnalysis: &awss3types.StorageClassAnalysis{
				DataExport: &awss3types.StorageClassAnalysisDataExport{
					OutputSchemaVersion: awss3types.StorageClassAnalysisSchemaVersionV1,
					Destination: &awss3types.AnalyticsExportDestination{
						S3BucketDestination: &awss3types.AnalyticsS3BucketDestination{
							Bucket: aws.String("arn:aws:s3:::" + bucket),
							Format: awss3types.AnalyticsS3ExportFileFormatCsv,
						},
					},
				},
			},
		},
	})
	require.NoError(t, err)
	gotA, err := c.GetBucketAnalyticsConfiguration(ctx, &awss3.GetBucketAnalyticsConfigurationInput{Bucket: aws.String(bucket), Id: aws.String("a1")})
	require.NoError(t, err)
	assert.Equal(t, "a1", aws.ToString(gotA.AnalyticsConfiguration.Id))
	listedA, err := c.ListBucketAnalyticsConfigurations(ctx, &awss3.ListBucketAnalyticsConfigurationsInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	assert.Len(t, listedA.AnalyticsConfigurationList, 1)

	_, err = c.PutBucketMetricsConfiguration(ctx, &awss3.PutBucketMetricsConfigurationInput{
		Bucket:               aws.String(bucket),
		Id:                   aws.String("m1"),
		MetricsConfiguration: &awss3types.MetricsConfiguration{Id: aws.String("m1")},
	})
	require.NoError(t, err)
	gotM, err := c.GetBucketMetricsConfiguration(ctx, &awss3.GetBucketMetricsConfigurationInput{Bucket: aws.String(bucket), Id: aws.String("m1")})
	require.NoError(t, err)
	assert.Equal(t, "m1", aws.ToString(gotM.MetricsConfiguration.Id))

	_, err = c.PutBucketIntelligentTieringConfiguration(ctx, &awss3.PutBucketIntelligentTieringConfigurationInput{
		Bucket: aws.String(bucket),
		Id:     aws.String("i1"),
		IntelligentTieringConfiguration: &awss3types.IntelligentTieringConfiguration{
			Id:     aws.String("i1"),
			Status: awss3types.IntelligentTieringStatusEnabled,
			Tierings: []awss3types.Tiering{{
				Days:       aws.Int32(90),
				AccessTier: awss3types.IntelligentTieringAccessTierArchiveAccess,
			}},
		},
	})
	require.NoError(t, err)
	gotI, err := c.GetBucketIntelligentTieringConfiguration(ctx, &awss3.GetBucketIntelligentTieringConfigurationInput{Bucket: aws.String(bucket), Id: aws.String("i1")})
	require.NoError(t, err)
	assert.Equal(t, "i1", aws.ToString(gotI.IntelligentTieringConfiguration.Id))

	_, err = c.PutBucketInventoryConfiguration(ctx, &awss3.PutBucketInventoryConfigurationInput{
		Bucket: aws.String(bucket),
		Id:     aws.String("v1"),
		InventoryConfiguration: &awss3types.InventoryConfiguration{
			Id:        aws.String("v1"),
			IsEnabled: aws.Bool(true),
			Destination: &awss3types.InventoryDestination{
				S3BucketDestination: &awss3types.InventoryS3BucketDestination{
					Bucket: aws.String("arn:aws:s3:::" + bucket),
					Format: awss3types.InventoryFormatCsv,
				},
			},
			IncludedObjectVersions: awss3types.InventoryIncludedObjectVersionsAll,
			Schedule:               &awss3types.InventorySchedule{Frequency: awss3types.InventoryFrequencyDaily},
		},
	})
	require.NoError(t, err)
	gotV, err := c.GetBucketInventoryConfiguration(ctx, &awss3.GetBucketInventoryConfigurationInput{Bucket: aws.String(bucket), Id: aws.String("v1")})
	require.NoError(t, err)
	assert.Equal(t, "v1", aws.ToString(gotV.InventoryConfiguration.Id))
	listedV, err := c.ListBucketInventoryConfigurations(ctx, &awss3.ListBucketInventoryConfigurationsInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	assert.Len(t, listedV.InventoryConfigurationList, 1)

	_, err = c.PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("cold.txt"), Body: strings.NewReader("cold"),
	})
	require.NoError(t, err)
	_, err = c.RestoreObject(ctx, &awss3.RestoreObjectInput{
		Bucket:         aws.String(bucket),
		Key:            aws.String("cold.txt"),
		RestoreRequest: &awss3types.RestoreRequest{Days: aws.Int32(2)},
	})
	require.NoError(t, err)
	head, err := c.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String("cold.txt")})
	require.NoError(t, err)
	assert.Contains(t, aws.ToString(head.Restore), "ongoing-request")
}
