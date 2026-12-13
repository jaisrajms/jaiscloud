package integration_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsbackup "github.com/aws/aws-sdk-go-v2/service/backup"
	backuptypes "github.com/aws/aws-sdk-go-v2/service/backup/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBackupVaultAndPlanLifecycle(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newBackupClient(t)

	const kmsKey = "arn:aws:kms:us-east-1:000000000000:key/1234"
	created, err := client.CreateBackupVault(ctx, &awsbackup.CreateBackupVaultInput{
		BackupVaultName:  aws.String("compat-vault"),
		EncryptionKeyArn: aws.String(kmsKey),
		BackupVaultTags:  map[string]string{"env": "test"},
	})
	require.NoError(t, err)
	assert.Equal(t, "compat-vault", aws.ToString(created.BackupVaultName))
	assert.Equal(t, "arn:aws:backup:us-east-1:000000000000:backup-vault:compat-vault", aws.ToString(created.BackupVaultArn))

	// Re-creating an existing vault returns the AWS already-exists error.
	_, err = client.CreateBackupVault(ctx, &awsbackup.CreateBackupVaultInput{
		BackupVaultName: aws.String("compat-vault"),
	})
	assertAWSError(t, err, "AlreadyExistsException")

	desc, err := client.DescribeBackupVault(ctx, &awsbackup.DescribeBackupVaultInput{
		BackupVaultName: aws.String("compat-vault"),
	})
	require.NoError(t, err)
	assert.Equal(t, kmsKey, aws.ToString(desc.EncryptionKeyArn))
	assert.Equal(t, int64(0), desc.NumberOfRecoveryPoints)
	assert.False(t, aws.ToBool(desc.Locked))

	vaults, err := client.ListBackupVaults(ctx, &awsbackup.ListBackupVaultsInput{})
	require.NoError(t, err)
	found := false
	for _, v := range vaults.BackupVaultList {
		if aws.ToString(v.BackupVaultName) == "compat-vault" {
			found = true
		}
	}
	assert.True(t, found)

	// Tags round-trip and UntagResource removes one.
	tags, err := client.ListTags(ctx, &awsbackup.ListTagsInput{ResourceArn: created.BackupVaultArn})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"env": "test"}, tags.Tags)
	_, err = client.TagResource(ctx, &awsbackup.TagResourceInput{
		ResourceArn: created.BackupVaultArn,
		Tags:        map[string]string{"owner": "compat"},
	})
	require.NoError(t, err)
	tags, err = client.ListTags(ctx, &awsbackup.ListTagsInput{ResourceArn: created.BackupVaultArn})
	require.NoError(t, err)
	assert.Equal(t, "compat", tags.Tags["owner"])
	_, err = client.UntagResource(ctx, &awsbackup.UntagResourceInput{
		ResourceArn: created.BackupVaultArn,
		TagKeyList:  []string{"owner"},
	})
	require.NoError(t, err)
	tags, err = client.ListTags(ctx, &awsbackup.ListTagsInput{ResourceArn: created.BackupVaultArn})
	require.NoError(t, err)
	assert.NotContains(t, tags.Tags, "owner")

	// Access policy.
	_, err = client.PutBackupVaultAccessPolicy(ctx, &awsbackup.PutBackupVaultAccessPolicyInput{
		BackupVaultName: aws.String("compat-vault"),
		Policy:          aws.String(`{"Version":"2012-10-17","Statement":[]}`),
	})
	require.NoError(t, err)
	policy, err := client.GetBackupVaultAccessPolicy(ctx, &awsbackup.GetBackupVaultAccessPolicyInput{
		BackupVaultName: aws.String("compat-vault"),
	})
	require.NoError(t, err)
	assert.Contains(t, aws.ToString(policy.Policy), "2012-10-17")

	// Notifications.
	_, err = client.PutBackupVaultNotifications(ctx, &awsbackup.PutBackupVaultNotificationsInput{
		BackupVaultName:   aws.String("compat-vault"),
		SNSTopicArn:       aws.String("arn:aws:sns:us-east-1:000000000000:backup"),
		BackupVaultEvents: []backuptypes.BackupVaultEvent{backuptypes.BackupVaultEventBackupJobCompleted},
	})
	require.NoError(t, err)
	notes, err := client.GetBackupVaultNotifications(ctx, &awsbackup.GetBackupVaultNotificationsInput{
		BackupVaultName: aws.String("compat-vault"),
	})
	require.NoError(t, err)
	assert.Equal(t, []backuptypes.BackupVaultEvent{backuptypes.BackupVaultEventBackupJobCompleted}, notes.BackupVaultEvents)

	// Lock configuration.
	_, err = client.PutBackupVaultLockConfiguration(ctx, &awsbackup.PutBackupVaultLockConfigurationInput{
		BackupVaultName:  aws.String("compat-vault"),
		MinRetentionDays: aws.Int64(30),
		MaxRetentionDays: aws.Int64(365),
	})
	require.NoError(t, err)
	desc, err = client.DescribeBackupVault(ctx, &awsbackup.DescribeBackupVaultInput{
		BackupVaultName: aws.String("compat-vault"),
	})
	require.NoError(t, err)
	assert.True(t, aws.ToBool(desc.Locked))
	assert.Equal(t, int64(30), aws.ToInt64(desc.MinRetentionDays))
	_, err = client.DeleteBackupVaultLockConfiguration(ctx, &awsbackup.DeleteBackupVaultLockConfigurationInput{
		BackupVaultName: aws.String("compat-vault"),
	})
	require.NoError(t, err)

	// Plan + selection.
	planOut, err := client.CreateBackupPlan(ctx, &awsbackup.CreateBackupPlanInput{
		BackupPlan: &backuptypes.BackupPlanInput{
			BackupPlanName: aws.String("compat-plan"),
			Rules: []backuptypes.BackupRuleInput{{
				RuleName:              aws.String("daily"),
				TargetBackupVaultName: aws.String("compat-vault"),
				ScheduleExpression:    aws.String("cron(0 12 * * ? *)"),
				Lifecycle: &backuptypes.Lifecycle{
					DeleteAfterDays: aws.Int64(30),
				},
			}},
		},
		BackupPlanTags: map[string]string{"env": "test"},
	})
	require.NoError(t, err)
	planID := aws.ToString(planOut.BackupPlanId)
	require.NotEmpty(t, planID)
	assert.NotEmpty(t, aws.ToString(planOut.BackupPlanArn))

	gotPlan, err := client.GetBackupPlan(ctx, &awsbackup.GetBackupPlanInput{BackupPlanId: aws.String(planID)})
	require.NoError(t, err)
	require.NotNil(t, gotPlan.BackupPlan)
	assert.Equal(t, "compat-plan", aws.ToString(gotPlan.BackupPlan.BackupPlanName))
	require.Len(t, gotPlan.BackupPlan.Rules, 1)
	assert.Equal(t, "daily", aws.ToString(gotPlan.BackupPlan.Rules[0].RuleName))

	updated, err := client.UpdateBackupPlan(ctx, &awsbackup.UpdateBackupPlanInput{
		BackupPlanId: aws.String(planID),
		BackupPlan: &backuptypes.BackupPlanInput{
			BackupPlanName: aws.String("compat-plan"),
			Rules: []backuptypes.BackupRuleInput{{
				RuleName:              aws.String("hourly"),
				TargetBackupVaultName: aws.String("compat-vault"),
				ScheduleExpression:    aws.String("cron(0 * * * ? *)"),
			}},
		},
	})
	require.NoError(t, err)
	assert.NotEqual(t, aws.ToString(planOut.VersionId), aws.ToString(updated.VersionId))

	plans, err := client.ListBackupPlans(ctx, &awsbackup.ListBackupPlansInput{})
	require.NoError(t, err)
	planFound := false
	for _, p := range plans.BackupPlansList {
		if aws.ToString(p.BackupPlanId) == planID {
			planFound = true
			assert.Equal(t, "compat-plan", aws.ToString(p.BackupPlanName))
		}
	}
	assert.True(t, planFound)

	selectionOut, err := client.CreateBackupSelection(ctx, &awsbackup.CreateBackupSelectionInput{
		BackupPlanId: aws.String(planID),
		BackupSelection: &backuptypes.BackupSelection{
			SelectionName: aws.String("compat-selection"),
			IamRoleArn:    aws.String("arn:aws:iam::000000000000:role/compat"),
			Resources:     []string{"arn:aws:s3:::compat-bucket"},
		},
	})
	require.NoError(t, err)
	selectionID := aws.ToString(selectionOut.SelectionId)
	require.NotEmpty(t, selectionID)

	gotSelection, err := client.GetBackupSelection(ctx, &awsbackup.GetBackupSelectionInput{
		BackupPlanId: aws.String(planID),
		SelectionId:  aws.String(selectionID),
	})
	require.NoError(t, err)
	require.NotNil(t, gotSelection.BackupSelection)
	assert.Equal(t, "compat-selection", aws.ToString(gotSelection.BackupSelection.SelectionName))

	selections, err := client.ListBackupSelections(ctx, &awsbackup.ListBackupSelectionsInput{
		BackupPlanId: aws.String(planID),
	})
	require.NoError(t, err)
	require.Len(t, selections.BackupSelectionsList, 1)
	assert.Equal(t, selectionID, aws.ToString(selections.BackupSelectionsList[0].SelectionId))

	// Delete in reverse order.
	_, err = client.DeleteBackupSelection(ctx, &awsbackup.DeleteBackupSelectionInput{
		BackupPlanId: aws.String(planID),
		SelectionId:  aws.String(selectionID),
	})
	require.NoError(t, err)
	_, err = client.DeleteBackupPlan(ctx, &awsbackup.DeleteBackupPlanInput{BackupPlanId: aws.String(planID)})
	require.NoError(t, err)
	_, err = client.DeleteBackupVaultNotifications(ctx, &awsbackup.DeleteBackupVaultNotificationsInput{
		BackupVaultName: aws.String("compat-vault"),
	})
	require.NoError(t, err)
	_, err = client.DeleteBackupVaultAccessPolicy(ctx, &awsbackup.DeleteBackupVaultAccessPolicyInput{
		BackupVaultName: aws.String("compat-vault"),
	})
	require.NoError(t, err)
	_, err = client.DeleteBackupVault(ctx, &awsbackup.DeleteBackupVaultInput{
		BackupVaultName: aws.String("compat-vault"),
	})
	require.NoError(t, err)

	_, err = client.DescribeBackupVault(ctx, &awsbackup.DescribeBackupVaultInput{
		BackupVaultName: aws.String("compat-vault"),
	})
	assertAWSError(t, err, "ResourceNotFoundException")
}
