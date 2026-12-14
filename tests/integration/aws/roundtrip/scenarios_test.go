//go:build roundtrip

package roundtrip

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsdynamo "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamotypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	awsecr "github.com/aws/aws-sdk-go-v2/service/ecr"
	ecrtypes "github.com/aws/aws-sdk-go-v2/service/ecr/types"
	awseb "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	kmstypes "github.com/aws/aws-sdk-go-v2/service/kms/types"
	awssm "github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	smtypes "github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
	sns "github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	sqssvc "github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	awsssm "github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func unique(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

// createKMSKey creates a throwaway KMS key for scenarios that need one and
// returns its key id and ARN.
func createKMSKey(t *testing.T, ctx context.Context) (string, string) {
	t.Helper()
	c := awskms.NewFromConfig(newConfig(t), func(o *awskms.Options) {
		o.BaseEndpoint = aws.String(host())
	})
	out, err := c.CreateKey(ctx, &awskms.CreateKeyInput{Description: aws.String("roundtrip helper key")})
	require.NoError(t, err)
	return aws.ToString(out.KeyMetadata.KeyId), aws.ToString(out.KeyMetadata.Arn)
}

func scenarioSSM(t *testing.T, ctx context.Context, tr *Tracker) {
	c := awsssm.NewFromConfig(newConfig(t), func(o *awsssm.Options) {
		o.BaseEndpoint = aws.String(host())
	})
	keyID, _ := createKMSKey(t, ctx)
	name := "/roundtrip/ssm-" + unique("p")

	_, err := c.PutParameter(ctx, &awsssm.PutParameterInput{
		Name:           aws.String(name),
		Value:          aws.String("value-1"),
		Type:           ssmtypes.ParameterTypeSecureString,
		Description:    aws.String("roundtrip parameter"),
		Tier:           ssmtypes.ParameterTierStandard,
		AllowedPattern: aws.String("^value-[0-9]+$"),
		DataType:       aws.String("text"),
		KeyId:          aws.String(keyID),
		Overwrite:      aws.Bool(true),
		Tags:           []ssmtypes.Tag{{Key: aws.String("env"), Value: aws.String("roundtrip")}},
	})
	require.NoError(t, err)
	tr.SetInput("ssm.PutParameter", "AllowedPattern", "DataType", "Description",
		"KeyId", "Overwrite", "Tags", "Tier")

	got, err := c.GetParameter(ctx, &awsssm.GetParameterInput{
		Name: aws.String(name), WithDecryption: aws.Bool(true),
	})
	require.NoError(t, err)
	param := got.Parameter
	assert.Equal(t, name, aws.ToString(param.Name))
	assert.Equal(t, "value-1", aws.ToString(param.Value))
	assert.Equal(t, ssmtypes.ParameterTypeSecureString, param.Type)
	assert.Equal(t, int64(1), param.Version)
	assert.Contains(t, aws.ToString(param.ARN), ":parameter/roundtrip/ssm-")
	tr.AssertOutput("ssm.GetParameter", "Parameter")

	// Metadata lives on DescribeParameters, not the Parameter shape.
	meta, err := c.DescribeParameters(ctx, &awsssm.DescribeParametersInput{
		ParameterFilters: []ssmtypes.ParameterStringFilter{{
			Key: aws.String("Name"), Option: aws.String("Equals"),
			Values: []string{name},
		}},
	})
	require.NoError(t, err)
	require.Len(t, meta.Parameters, 1)
	assert.Equal(t, "roundtrip parameter", aws.ToString(meta.Parameters[0].Description))
	assert.Equal(t, keyID, aws.ToString(meta.Parameters[0].KeyId))
	assert.Equal(t, ssmtypes.ParameterTierStandard, meta.Parameters[0].Tier)
	assert.NotEmpty(t, aws.ToString(meta.Parameters[0].ARN))

	// Update changes the value and clears the description; tags survive.
	_, err = c.PutParameter(ctx, &awsssm.PutParameterInput{
		Name: aws.String(name), Value: aws.String("value-2"),
		Type:      ssmtypes.ParameterTypeSecureString,
		Overwrite: aws.Bool(true),
	})
	require.NoError(t, err)
	got, err = c.GetParameter(ctx, &awsssm.GetParameterInput{
		Name: aws.String(name), WithDecryption: aws.Bool(true),
	})
	require.NoError(t, err)
	assert.Equal(t, "value-2", aws.ToString(got.Parameter.Value))
	assert.Equal(t, int64(2), got.Parameter.Version)

	meta, err = c.DescribeParameters(ctx, &awsssm.DescribeParametersInput{
		ParameterFilters: []ssmtypes.ParameterStringFilter{{
			Key: aws.String("Name"), Option: aws.String("Equals"), Values: []string{name},
		}},
	})
	require.NoError(t, err)
	require.Len(t, meta.Parameters, 1)
	assert.Equal(t, "", aws.ToString(meta.Parameters[0].Description), "empty description clears")

	tags, err := c.ListTagsForResource(ctx, &awsssm.ListTagsForResourceInput{
		ResourceType: ssmtypes.ResourceTypeForTaggingParameter,
		ResourceId:   aws.String(name),
	})
	require.NoError(t, err)
	require.Len(t, tags.TagList, 1)
	assert.Equal(t, "env", aws.ToString(tags.TagList[0].Key))
}

func scenarioSecretsManager(t *testing.T, ctx context.Context, tr *Tracker) {
	c := awssm.NewFromConfig(newConfig(t), func(o *awssm.Options) {
		o.BaseEndpoint = aws.String(host())
	})
	_, keyARN := createKMSKey(t, ctx)
	name := "roundtrip/sm-" + unique("s")

	created, err := c.CreateSecret(ctx, &awssm.CreateSecretInput{
		Name:         aws.String(name),
		Description:  aws.String("roundtrip secret"),
		KmsKeyId:     aws.String(keyARN),
		SecretString: aws.String("secret-value"),
		Tags:         []smtypes.Tag{{Key: aws.String("env"), Value: aws.String("roundtrip")}},
	})
	require.NoError(t, err)
	tr.SetInput("secretsmanager.CreateSecret", "Description", "KmsKeyId", "SecretString", "Tags")

	arn := aws.ToString(created.ARN)
	desc, err := c.DescribeSecret(ctx, &awssm.DescribeSecretInput{SecretId: aws.String(arn)})
	require.NoError(t, err)
	assert.Equal(t, arn, aws.ToString(desc.ARN))
	assert.Equal(t, name, aws.ToString(desc.Name))
	assert.Equal(t, "roundtrip secret", aws.ToString(desc.Description))
	assert.Equal(t, keyARN, aws.ToString(desc.KmsKeyId))
	assert.False(t, aws.ToBool(desc.RotationEnabled))
	assert.Empty(t, aws.ToString(desc.RotationLambdaARN))
	assert.Nil(t, desc.RotationRules)
	assert.NotNil(t, desc.CreatedDate)
	assert.NotNil(t, desc.LastChangedDate)
	require.Len(t, desc.Tags, 1)
	assert.Equal(t, "env", aws.ToString(desc.Tags[0].Key))
	assert.NotEmpty(t, desc.VersionIdsToStages)

	levels := map[string]bool{}
	for _, stages := range desc.VersionIdsToStages {
		for _, s := range stages {
			levels[s] = true
		}
	}
	assert.True(t, levels["AWSCURRENT"])
	tr.AssertOutput("secretsmanager.DescribeSecret",
		"ARN", "CreatedDate", "Description", "KmsKeyId", "LastChangedDate",
		"Name", "RotationEnabled", "RotationLambdaARN", "RotationRules",
		"Tags", "VersionIdsToStages")

	val, err := c.GetSecretValue(ctx, &awssm.GetSecretValueInput{SecretId: aws.String(arn)})
	require.NoError(t, err)
	assert.Equal(t, "secret-value", aws.ToString(val.SecretString))

	// Update clears the description; the value remains readable by ARN.
	_, err = c.UpdateSecret(ctx, &awssm.UpdateSecretInput{
		SecretId: aws.String(arn), Description: aws.String(""),
	})
	require.NoError(t, err)
	desc, err = c.DescribeSecret(ctx, &awssm.DescribeSecretInput{SecretId: aws.String(arn)})
	require.NoError(t, err)
	assert.Equal(t, "", aws.ToString(desc.Description))

	_, err = c.TagResource(ctx, &awssm.TagResourceInput{
		SecretId: aws.String(arn),
		Tags:     []smtypes.Tag{{Key: aws.String("team"), Value: aws.String("roundtrip")}},
	})
	require.NoError(t, err)
	desc, err = c.DescribeSecret(ctx, &awssm.DescribeSecretInput{SecretId: aws.String(arn)})
	require.NoError(t, err)
	assert.Len(t, desc.Tags, 2)
}

func scenarioSNS(t *testing.T, ctx context.Context, tr *Tracker) {
	c := sns.NewFromConfig(newConfig(t), func(o *sns.Options) {
		o.BaseEndpoint = aws.String(host())
	})
	name := unique("roundtrip-sns")

	out, err := c.CreateTopic(ctx, &sns.CreateTopicInput{
		Name: aws.String(name),
		Attributes: map[string]string{
			"DisplayName": "Roundtrip Display",
		},
		Tags: []snstypes.Tag{{Key: aws.String("env"), Value: aws.String("roundtrip")}},
	})
	require.NoError(t, err)
	tr.SetInput("sns.CreateTopic", "Attributes", "Tags")
	arn := aws.ToString(out.TopicArn)
	require.NotEmpty(t, arn)

	attrs, err := c.GetTopicAttributes(ctx, &sns.GetTopicAttributesInput{TopicArn: aws.String(arn)})
	require.NoError(t, err)
	assert.Equal(t, "Roundtrip Display", attrs.Attributes["DisplayName"])
	assert.Equal(t, "false", attrs.Attributes["FifoTopic"])
	tr.AssertOutput("sns.GetTopicAttributes", "Attributes")

	_, err = c.SetTopicAttributes(ctx, &sns.SetTopicAttributesInput{
		TopicArn:       aws.String(arn),
		AttributeName:  aws.String("DisplayName"),
		AttributeValue: aws.String("Changed Display"),
	})
	require.NoError(t, err)
	attrs, err = c.GetTopicAttributes(ctx, &sns.GetTopicAttributesInput{TopicArn: aws.String(arn)})
	require.NoError(t, err)
	assert.Equal(t, "Changed Display", attrs.Attributes["DisplayName"])

	tags, err := c.ListTagsForResource(ctx, &sns.ListTagsForResourceInput{ResourceArn: aws.String(arn)})
	require.NoError(t, err)
	require.Len(t, tags.Tags, 1)
}

func scenarioSQS(t *testing.T, ctx context.Context, tr *Tracker) {
	c := sqssvc.NewFromConfig(newConfig(t), func(o *sqssvc.Options) {
		o.BaseEndpoint = aws.String(host())
	})
	name := unique("roundtrip-sqs")

	out, err := c.CreateQueue(ctx, &sqssvc.CreateQueueInput{
		QueueName: aws.String(name),
		Attributes: map[string]string{
			"VisibilityTimeout":             "30",
			"MessageRetentionPeriod":        "600",
			"ReceiveMessageWaitTimeSeconds": "5",
		},
		Tags: map[string]string{"env": "roundtrip"},
	})
	require.NoError(t, err)
	tr.SetInput("sqs.CreateQueue", "Attributes", "Tags")
	url := aws.ToString(out.QueueUrl)

	attrs, err := c.GetQueueAttributes(ctx, &sqssvc.GetQueueAttributesInput{
		QueueUrl: aws.String(url),
		AttributeNames: []sqstypes.QueueAttributeName{
			sqstypes.QueueAttributeNameAll,
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "30", attrs.Attributes["VisibilityTimeout"])
	assert.Equal(t, "600", attrs.Attributes["MessageRetentionPeriod"])
	assert.Equal(t, "5", attrs.Attributes["ReceiveMessageWaitTimeSeconds"])
	tr.AssertOutput("sqs.GetQueueAttributes", "Attributes")

	_, err = c.SetQueueAttributes(ctx, &sqssvc.SetQueueAttributesInput{
		QueueUrl:   aws.String(url),
		Attributes: map[string]string{"VisibilityTimeout": "45"},
	})
	require.NoError(t, err)
	attrs, err = c.GetQueueAttributes(ctx, &sqssvc.GetQueueAttributesInput{
		QueueUrl:       aws.String(url),
		AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameVisibilityTimeout},
	})
	require.NoError(t, err)
	assert.Equal(t, "45", attrs.Attributes["VisibilityTimeout"])

	tags, err := c.ListQueueTags(ctx, &sqssvc.ListQueueTagsInput{QueueUrl: aws.String(url)})
	require.NoError(t, err)
	assert.Equal(t, "roundtrip", tags.Tags["env"])
}

func scenarioEventBridge(t *testing.T, ctx context.Context, tr *Tracker) {
	c := awseb.NewFromConfig(newConfig(t), func(o *awseb.Options) {
		o.BaseEndpoint = aws.String(host())
	})
	busName := unique("roundtrip-bus")

	_, err := c.CreateEventBus(ctx, &awseb.CreateEventBusInput{
		Name:        aws.String(busName),
		Description: aws.String("roundtrip bus"),
		Tags:        []ebtypes.Tag{{Key: aws.String("env"), Value: aws.String("roundtrip")}},
	})
	require.NoError(t, err)
	tr.SetInput("events.CreateEventBus", "Description", "Tags")

	bus, err := c.DescribeEventBus(ctx, &awseb.DescribeEventBusInput{Name: aws.String(busName)})
	require.NoError(t, err)
	assert.Equal(t, busName, aws.ToString(bus.Name))
	assert.Equal(t, "roundtrip bus", aws.ToString(bus.Description))
	assert.Contains(t, aws.ToString(bus.Arn), ":event-bus/"+busName)
	assert.NotNil(t, bus.CreationTime)
	tr.AssertOutput("events.DescribeEventBus", "Arn", "CreationTime", "Description", "Name")

	ruleName := unique("roundtrip-rule")
	_, err = c.PutRule(ctx, &awseb.PutRuleInput{
		Name:               aws.String(ruleName),
		EventBusName:       aws.String(busName),
		Description:        aws.String("roundtrip rule"),
		EventPattern:       aws.String(`{"source":["roundtrip"]}`),
		ScheduleExpression: aws.String("rate(5 minutes)"),
		State:              ebtypes.RuleStateEnabled,
		Tags:               []ebtypes.Tag{{Key: aws.String("env"), Value: aws.String("roundtrip")}},
	})
	require.NoError(t, err)
	tr.SetInput("events.PutRule", "Description", "EventBusName", "EventPattern",
		"ScheduleExpression", "State", "Tags")

	rule, err := c.DescribeRule(ctx, &awseb.DescribeRuleInput{
		Name: aws.String(ruleName), EventBusName: aws.String(busName),
	})
	require.NoError(t, err)
	assert.Equal(t, ruleName, aws.ToString(rule.Name))
	assert.Equal(t, busName, aws.ToString(rule.EventBusName))
	assert.Equal(t, "roundtrip rule", aws.ToString(rule.Description))
	assert.Contains(t, aws.ToString(rule.Arn), ":rule/"+busName+"/"+ruleName)
	assert.Equal(t, `{"source":["roundtrip"]}`, aws.ToString(rule.EventPattern))
	assert.Equal(t, "rate(5 minutes)", aws.ToString(rule.ScheduleExpression))
	assert.Equal(t, ebtypes.RuleStateEnabled, rule.State)
	tr.AssertOutput("events.DescribeRule", "Arn", "Description", "EventBusName",
		"EventPattern", "Name", "ScheduleExpression", "State")

	// Update: disable and clear the description.
	_, err = c.PutRule(ctx, &awseb.PutRuleInput{
		Name:         aws.String(ruleName),
		EventBusName: aws.String(busName),
		State:        ebtypes.RuleStateDisabled,
		Description:  aws.String(""),
	})
	require.NoError(t, err)
	rule, err = c.DescribeRule(ctx, &awseb.DescribeRuleInput{
		Name: aws.String(ruleName), EventBusName: aws.String(busName),
	})
	require.NoError(t, err)
	assert.Equal(t, ebtypes.RuleStateDisabled, rule.State)
	assert.Equal(t, "", aws.ToString(rule.Description))
}

func scenarioKMS(t *testing.T, ctx context.Context, tr *Tracker) {
	c := awskms.NewFromConfig(newConfig(t), func(o *awskms.Options) {
		o.BaseEndpoint = aws.String(host())
	})

	out, err := c.CreateKey(ctx, &awskms.CreateKeyInput{
		Description: aws.String("roundtrip key"),
		KeySpec:     kmstypes.KeySpecSymmetricDefault,
		KeyUsage:    kmstypes.KeyUsageTypeEncryptDecrypt,
		Tags:        []kmstypes.Tag{{TagKey: aws.String("env"), TagValue: aws.String("roundtrip")}},
	})
	require.NoError(t, err)
	tr.SetInput("kms.CreateKey", "Description", "KeySpec", "KeyUsage", "Tags")
	meta := out.KeyMetadata
	require.NotEmpty(t, aws.ToString(meta.KeyId))

	desc, err := c.DescribeKey(ctx, &awskms.DescribeKeyInput{KeyId: meta.KeyId})
	require.NoError(t, err)
	got := desc.KeyMetadata
	assert.Equal(t, "roundtrip key", aws.ToString(got.Description))
	assert.Equal(t, kmstypes.KeySpecSymmetricDefault, got.KeySpec)
	assert.Equal(t, kmstypes.KeyUsageTypeEncryptDecrypt, got.KeyUsage)
	assert.True(t, got.Enabled)
	assert.Equal(t, kmstypes.KeyStateEnabled, got.KeyState)
	assert.Contains(t, aws.ToString(got.Arn), ":key/"+aws.ToString(got.KeyId))
	assert.NotNil(t, got.CreationDate)
	tr.AssertOutput("kms.DescribeKey", "KeyMetadata")

	_, err = c.UpdateKeyDescription(ctx, &awskms.UpdateKeyDescriptionInput{
		KeyId: meta.KeyId, Description: aws.String(""),
	})
	require.NoError(t, err)
	desc, err = c.DescribeKey(ctx, &awskms.DescribeKeyInput{KeyId: meta.KeyId})
	require.NoError(t, err)
	assert.Equal(t, "", aws.ToString(desc.KeyMetadata.Description))

	tags, err := c.ListResourceTags(ctx, &awskms.ListResourceTagsInput{KeyId: meta.KeyId})
	require.NoError(t, err)
	require.Len(t, tags.Tags, 1)
	assert.Equal(t, "env", aws.ToString(tags.Tags[0].TagKey))
}

func scenarioECR(t *testing.T, ctx context.Context, tr *Tracker) {
	c := awsecr.NewFromConfig(newConfig(t), func(o *awsecr.Options) {
		o.BaseEndpoint = aws.String(host())
	})
	name := unique("roundtrip-ecr")

	_, err := c.CreateRepository(ctx, &awsecr.CreateRepositoryInput{
		RepositoryName:     aws.String(name),
		ImageTagMutability: ecrtypes.ImageTagMutabilityImmutable,
		ImageScanningConfiguration: &ecrtypes.ImageScanningConfiguration{
			ScanOnPush: true,
		},
		EncryptionConfiguration: &ecrtypes.EncryptionConfiguration{
			EncryptionType: ecrtypes.EncryptionTypeAes256,
		},
		Tags: []ecrtypes.Tag{{Key: aws.String("env"), Value: aws.String("roundtrip")}},
	})
	require.NoError(t, err)
	tr.SetInput("ecr.CreateRepository", "EncryptionConfiguration",
		"ImageScanningConfiguration", "ImageTagMutability", "Tags")

	out, err := c.DescribeRepositories(ctx, &awsecr.DescribeRepositoriesInput{
		RepositoryNames: []string{name},
	})
	require.NoError(t, err)
	require.Len(t, out.Repositories, 1)
	repo := out.Repositories[0]
	assert.Equal(t, name, aws.ToString(repo.RepositoryName))
	assert.Contains(t, aws.ToString(repo.RepositoryArn), ":repository/"+name)
	assert.NotEmpty(t, aws.ToString(repo.RepositoryUri))
	assert.Equal(t, ecrtypes.ImageTagMutabilityImmutable, repo.ImageTagMutability)
	require.NotNil(t, repo.ImageScanningConfiguration)
	assert.True(t, repo.ImageScanningConfiguration.ScanOnPush)
	require.NotNil(t, repo.EncryptionConfiguration)
	assert.Equal(t, ecrtypes.EncryptionTypeAes256, repo.EncryptionConfiguration.EncryptionType)
	assert.Equal(t, aws.ToString(repo.RepositoryArn), aws.ToString(repo.RepositoryArn))
	tr.AssertOutput("ecr.DescribeRepositories", "Repositories")

	_, err = c.PutImageTagMutability(ctx, &awsecr.PutImageTagMutabilityInput{
		RepositoryName:     aws.String(name),
		ImageTagMutability: ecrtypes.ImageTagMutabilityMutable,
	})
	require.NoError(t, err)
	out, err = c.DescribeRepositories(ctx, &awsecr.DescribeRepositoriesInput{
		RepositoryNames: []string{name},
	})
	require.NoError(t, err)
	assert.Equal(t, ecrtypes.ImageTagMutabilityMutable, out.Repositories[0].ImageTagMutability)

	tags, err := c.ListTagsForResource(ctx, &awsecr.ListTagsForResourceInput{
		ResourceArn: out.Repositories[0].RepositoryArn,
	})
	require.NoError(t, err)
	require.Len(t, tags.Tags, 1)
}

func scenarioIAM(t *testing.T, ctx context.Context, tr *Tracker) {
	c := awsiam.NewFromConfig(newConfig(t), func(o *awsiam.Options) {
		o.BaseEndpoint = aws.String(host())
	})
	// A permissions boundary needs an existing policy.
	polName := unique("roundtrip-boundary")
	pol, err := c.CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String(polName),
		PolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[]}`),
	})
	require.NoError(t, err)

	roleName := unique("roundtrip-role")
	_, err = c.CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName:                 aws.String(roleName),
		AssumeRolePolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[]}`),
		Path:                     aws.String("/roundtrip/"),
		Description:              aws.String("roundtrip role"),
		MaxSessionDuration:       aws.Int32(7200),
		PermissionsBoundary:      pol.Policy.Arn,
		Tags:                     []iamtypes.Tag{{Key: aws.String("env"), Value: aws.String("roundtrip")}},
	})
	require.NoError(t, err)
	tr.SetInput("iam.CreateRole", "Description", "MaxSessionDuration", "Path",
		"PermissionsBoundary", "Tags")

	out, err := c.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String(roleName)})
	require.NoError(t, err)
	role := out.Role
	assert.Equal(t, roleName, aws.ToString(role.RoleName))
	assert.Equal(t, "/roundtrip/", aws.ToString(role.Path))
	assert.Equal(t, "roundtrip role", aws.ToString(role.Description))
	assert.Equal(t, int32(7200), aws.ToInt32(role.MaxSessionDuration))
	assert.Equal(t, aws.ToString(pol.Policy.Arn), aws.ToString(role.PermissionsBoundary.PermissionsBoundaryArn))
	assert.NotEmpty(t, aws.ToString(role.RoleId))
	assert.NotNil(t, role.CreateDate)
	assert.Contains(t, aws.ToString(role.AssumeRolePolicyDocument), "Version")
	require.Len(t, role.Tags, 1)
	assert.Contains(t, aws.ToString(role.Arn), ":role/roundtrip/"+roleName)
	tr.AssertOutput("iam.GetRole", "Role")

	_, err = c.UpdateRoleDescription(ctx, &awsiam.UpdateRoleDescriptionInput{
		RoleName: aws.String(roleName), Description: aws.String(""),
	})
	require.NoError(t, err)
	out, err = c.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String(roleName)})
	require.NoError(t, err)
	assert.Equal(t, "", aws.ToString(out.Role.Description))
}

func scenarioDynamoDB(t *testing.T, ctx context.Context, tr *Tracker) {
	c := awsdynamo.NewFromConfig(newConfig(t), func(o *awsdynamo.Options) {
		o.BaseEndpoint = aws.String(host())
	})
	name := unique("roundtrip-ddb")

	_, err := c.CreateTable(ctx, &awsdynamo.CreateTableInput{
		TableName: aws.String(name),
		AttributeDefinitions: []dynamotypes.AttributeDefinition{{
			AttributeName: aws.String("id"), AttributeType: dynamotypes.ScalarAttributeTypeS,
		}},
		KeySchema: []dynamotypes.KeySchemaElement{{
			AttributeName: aws.String("id"), KeyType: dynamotypes.KeyTypeHash,
		}},
		BillingMode: dynamotypes.BillingModeProvisioned,
		ProvisionedThroughput: &dynamotypes.ProvisionedThroughput{
			ReadCapacityUnits: aws.Int64(5), WriteCapacityUnits: aws.Int64(5),
		},
		StreamSpecification: &dynamotypes.StreamSpecification{
			StreamEnabled:  aws.Bool(true),
			StreamViewType: dynamotypes.StreamViewTypeNewAndOldImages,
		},
		SSESpecification: &dynamotypes.SSESpecification{
			Enabled: aws.Bool(true),
			SSEType: dynamotypes.SSETypeKms,
		},
		DeletionProtectionEnabled: aws.Bool(true),
		Tags:                      []dynamotypes.Tag{{Key: aws.String("env"), Value: aws.String("roundtrip")}},
	})
	require.NoError(t, err)
	tr.SetInput("dynamodb.CreateTable", "BillingMode", "DeletionProtectionEnabled",
		"ProvisionedThroughput", "SSESpecification", "StreamSpecification", "Tags")

	out, err := c.DescribeTable(ctx, &awsdynamo.DescribeTableInput{TableName: aws.String(name)})
	require.NoError(t, err)
	table := out.Table
	assert.Equal(t, name, aws.ToString(table.TableName))
	assert.Equal(t, dynamotypes.TableStatusActive, table.TableStatus)
	assert.NotEmpty(t, aws.ToString(table.TableArn))
	assert.NotEmpty(t, aws.ToString(table.TableId))
	assert.NotNil(t, table.CreationDateTime)
	require.NotNil(t, table.ProvisionedThroughput)
	assert.Equal(t, int64(5), aws.ToInt64(table.ProvisionedThroughput.ReadCapacityUnits))
	assert.Equal(t, int64(5), aws.ToInt64(table.ProvisionedThroughput.WriteCapacityUnits))
	require.NotNil(t, table.StreamSpecification)
	assert.True(t, aws.ToBool(table.StreamSpecification.StreamEnabled))
	assert.Equal(t, dynamotypes.StreamViewTypeNewAndOldImages, table.StreamSpecification.StreamViewType)
	assert.True(t, aws.ToBool(table.DeletionProtectionEnabled))
	assert.Len(t, table.KeySchema, 1)
	assert.Len(t, table.AttributeDefinitions, 1)
	tr.AssertOutput("dynamodb.DescribeTable", "Table")

	_, err = c.UpdateTable(ctx, &awsdynamo.UpdateTableInput{
		TableName:                 aws.String(name),
		DeletionProtectionEnabled: aws.Bool(false),
	})
	require.NoError(t, err)
	out, err = c.DescribeTable(ctx, &awsdynamo.DescribeTableInput{TableName: aws.String(name)})
	require.NoError(t, err)
	assert.False(t, aws.ToBool(out.Table.DeletionProtectionEnabled))

	tags, err := c.ListTagsOfResource(ctx, &awsdynamo.ListTagsOfResourceInput{
		ResourceArn: out.Table.TableArn,
	})
	require.NoError(t, err)
	require.Len(t, tags.Tags, 1)
}

var _ = awssm.NewFromConfig
