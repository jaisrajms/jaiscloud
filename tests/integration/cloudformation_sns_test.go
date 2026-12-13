package integration_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscf "github.com/aws/aws-sdk-go-v2/service/cloudformation"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const snsDisplayNameTemplate = `{
  "AWSTemplateFormatVersion": "2010-09-09",
  "Resources": {
    "NamedTopic": {
      "Type": "AWS::SNS::Topic",
      "Properties": {"TopicName": "cfn-dn-named", "DisplayName": "CFN Display"}
    },
    "BareTopic": {
      "Type": "AWS::SNS::Topic",
      "Properties": {"TopicName": "cfn-dn-bare"}
    }
  }
}`

// AWS::SNS::Topic.DisplayName is applied when the stack is created, not only
// on a later update, and a topic without it reports an empty DisplayName.
func TestCF_SNSTopicDisplayNameAtCreate(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	cf := newCFClient(t)
	snsClient := newSNSClient(t)

	_, err := cf.CreateStack(ctx, &awscf.CreateStackInput{
		StackName:    aws.String("cfn-dn-stack"),
		TemplateBody: aws.String(snsDisplayNameTemplate),
	})
	require.NoError(t, err)

	resOut, err := cf.DescribeStackResources(ctx, &awscf.DescribeStackResourcesInput{
		StackName: aws.String("cfn-dn-stack"),
	})
	require.NoError(t, err)

	arns := map[string]string{}
	for _, r := range resOut.StackResources {
		arns[aws.ToString(r.LogicalResourceId)] = aws.ToString(r.PhysicalResourceId)
	}
	require.Contains(t, arns, "NamedTopic")
	require.Contains(t, arns, "BareTopic")

	named, err := snsClient.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(arns["NamedTopic"])})
	require.NoError(t, err)
	assert.Equal(t, "CFN Display", named.Attributes["DisplayName"])

	bare, err := snsClient.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(arns["BareTopic"])})
	require.NoError(t, err)
	got, ok := bare.Attributes["DisplayName"]
	assert.True(t, ok, "real SNS returns DisplayName even when it is unset")
	assert.Equal(t, "", got)
}
