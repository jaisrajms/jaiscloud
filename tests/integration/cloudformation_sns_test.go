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

	named := stackResourceID(t, cf, "cfn-dn-stack", "NamedTopic")
	bare := stackResourceID(t, cf, "cfn-dn-stack", "BareTopic")

	namedAttrs, err := snsClient.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(named)})
	require.NoError(t, err)
	assert.Equal(t, "CFN Display", namedAttrs.Attributes["DisplayName"])

	bareAttrs, err := snsClient.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(bare)})
	require.NoError(t, err)
	got, ok := bareAttrs.Attributes["DisplayName"]
	assert.True(t, ok, "real SNS returns DisplayName even when it is unset")
	assert.Equal(t, "", got)
}

const snsPropertiesTemplate = `{
  "AWSTemplateFormatVersion": "2010-09-09",
  "Resources": {
    "Queue": {
      "Type": "AWS::SQS::Queue",
      "Properties": {"QueueName": "cfn-props-queue"}
    },
    "Topic": {
      "Type": "AWS::SNS::Topic",
      "Properties": {
        "TopicName": "cfn-props-topic",
        "DisplayName": "CFN Display",
        "KmsMasterKeyId": "alias/aws/sns",
        "TracingConfig": "Active",
        "SignatureVersion": "2",
        "MaximumMessageSize": 4096,
        "Tags": [{"Key": "env", "Value": "prod"}],
        "Subscription": [{"Protocol": "sqs", "Endpoint": {"Fn::GetAtt": ["Queue", "Arn"]}}],
        "DeliveryStatusLogging": [{
          "Protocol": "sqs",
          "SuccessFeedbackRoleArn": "arn:aws:iam::000000000000:role/feedback",
          "FailureFeedbackRoleArn": "arn:aws:iam::000000000000:role/feedback-fail",
          "SuccessFeedbackSampleRate": 50
        }],
        "DataProtectionPolicy": {"Version": "2021-06-01", "Statement": []}
      }
    }
  }
}`

func TestCF_SNSTopicProperties(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	cf := newCFClient(t)
	snsClient := newSNSClient(t)

	_, err := cf.CreateStack(ctx, &awscf.CreateStackInput{
		StackName:    aws.String("cfn-props-stack"),
		TemplateBody: aws.String(snsPropertiesTemplate),
	})
	require.NoError(t, err)

	topicARN := stackResourceID(t, cf, "cfn-props-stack", "Topic")
	attrs, err := snsClient.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(topicARN)})
	require.NoError(t, err)
	assert.Equal(t, "CFN Display", attrs.Attributes["DisplayName"])
	assert.Equal(t, "alias/aws/sns", attrs.Attributes["KmsMasterKeyId"])
	assert.Equal(t, "Active", attrs.Attributes["TracingConfig"])
	assert.Equal(t, "2", attrs.Attributes["SignatureVersion"])
	assert.Equal(t, "4096", attrs.Attributes["MaximumMessageSize"])
	assert.Equal(t, "arn:aws:iam::000000000000:role/feedback", attrs.Attributes["SQSSuccessFeedbackRoleArn"])
	assert.Equal(t, "arn:aws:iam::000000000000:role/feedback-fail", attrs.Attributes["SQSFailureFeedbackRoleArn"])
	assert.Equal(t, "50", attrs.Attributes["SQSSuccessFeedbackSampleRate"])

	tags, err := snsClient.ListTagsForResource(ctx, &awssns.ListTagsForResourceInput{ResourceArn: aws.String(topicARN)})
	require.NoError(t, err)
	require.Len(t, tags.Tags, 1)
	assert.Equal(t, "env", aws.ToString(tags.Tags[0].Key))
	assert.Equal(t, "prod", aws.ToString(tags.Tags[0].Value))

	subs, err := snsClient.ListSubscriptionsByTopic(ctx, &awssns.ListSubscriptionsByTopicInput{TopicArn: aws.String(topicARN)})
	require.NoError(t, err)
	require.Len(t, subs.Subscriptions, 1)
	assert.Equal(t, "sqs", aws.ToString(subs.Subscriptions[0].Protocol))
	assert.Equal(t, "arn:aws:sqs:us-east-1:000000000000:cfn-props-queue", aws.ToString(subs.Subscriptions[0].Endpoint))

	policy, err := snsClient.GetDataProtectionPolicy(ctx, &awssns.GetDataProtectionPolicyInput{ResourceArn: aws.String(topicARN)})
	require.NoError(t, err)
	assert.JSONEq(t, `{"Version":"2021-06-01","Statement":[]}`, aws.ToString(policy.DataProtectionPolicy))
}

const snsUpdatedPropertiesTemplate = `{
  "AWSTemplateFormatVersion": "2010-09-09",
  "Resources": {
    "Queue": {
      "Type": "AWS::SQS::Queue",
      "Properties": {"QueueName": "cfn-update-queue"}
    },
    "Topic": {
      "Type": "AWS::SNS::Topic",
      "Properties": {
        "TopicName": "cfn-update-topic",
        "DisplayName": "Updated Display",
        "KmsMasterKeyId": "alias/other",
        "SignatureVersion": "1",
        "Tags": [{"Key": "env", "Value": "dev"}, {"Key": "team", "Value": "core"}],
        "Subscription": [{
          "Protocol": "sqs",
          "Endpoint": {"Fn::GetAtt": ["Queue", "Arn"]},
          "RawMessageDelivery": true
        }],
        "DeliveryStatusLogging": [{
          "Protocol": "lambda",
          "SuccessFeedbackRoleArn": "arn:aws:iam::000000000000:role/lambda-feedback",
          "SuccessFeedbackSampleRate": 10
        }],
        "DataProtectionPolicy": {"Version": "2021-06-01", "Name": "updated", "Statement": []}
      }
    }
  }
}`

const snsCreatedForUpdateTemplate = `{
  "AWSTemplateFormatVersion": "2010-09-09",
  "Resources": {
    "Queue": {
      "Type": "AWS::SQS::Queue",
      "Properties": {"QueueName": "cfn-update-queue"}
    },
    "Topic": {
      "Type": "AWS::SNS::Topic",
      "Properties": {
        "TopicName": "cfn-update-topic",
        "DisplayName": "Original Display",
        "KmsMasterKeyId": "alias/aws/sns",
        "TracingConfig": "Active",
        "SignatureVersion": "2",
        "MaximumMessageSize": 4096,
        "Tags": [{"Key": "env", "Value": "prod"}],
        "Subscription": [{"Protocol": "sqs", "Endpoint": {"Fn::GetAtt": ["Queue", "Arn"]}}],
        "DeliveryStatusLogging": [{
          "Protocol": "sqs",
          "SuccessFeedbackRoleArn": "arn:aws:iam::000000000000:role/feedback"
        }]
      }
    }
  }
}`

const snsClearedPropertiesTemplate = `{
  "AWSTemplateFormatVersion": "2010-09-09",
  "Resources": {
    "Queue": {
      "Type": "AWS::SQS::Queue",
      "Properties": {"QueueName": "cfn-update-queue"}
    },
    "Topic": {
      "Type": "AWS::SNS::Topic",
      "Properties": {"TopicName": "cfn-update-topic"}
    }
  }
}`

func TestCF_SNSTopicUpdate(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	cf := newCFClient(t)
	snsClient := newSNSClient(t)

	_, err := cf.CreateStack(ctx, &awscf.CreateStackInput{
		StackName:    aws.String("cfn-update-stack"),
		TemplateBody: aws.String(snsCreatedForUpdateTemplate),
	})
	require.NoError(t, err)
	topicARN := stackResourceID(t, cf, "cfn-update-stack", "Topic")

	_, err = cf.UpdateStack(ctx, &awscf.UpdateStackInput{
		StackName:    aws.String("cfn-update-stack"),
		TemplateBody: aws.String(snsUpdatedPropertiesTemplate),
	})
	require.NoError(t, err)

	attrs, err := snsClient.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(topicARN)})
	require.NoError(t, err)
	assert.Equal(t, "Updated Display", attrs.Attributes["DisplayName"])
	assert.Equal(t, "alias/other", attrs.Attributes["KmsMasterKeyId"])
	assert.Equal(t, "1", attrs.Attributes["SignatureVersion"])
	assert.Equal(t, "PassThrough", attrs.Attributes["TracingConfig"], "removed TracingConfig resets to the default")
	assert.Equal(t, "", attrs.Attributes["MaximumMessageSize"], "removed MaximumMessageSize is cleared")
	assert.Equal(t, "", attrs.Attributes["SQSSuccessFeedbackRoleArn"], "old protocol feedback is cleared")
	assert.Equal(t, "arn:aws:iam::000000000000:role/lambda-feedback", attrs.Attributes["LambdaSuccessFeedbackRoleArn"])
	assert.Equal(t, "10", attrs.Attributes["LambdaSuccessFeedbackSampleRate"])

	tags, err := snsClient.ListTagsForResource(ctx, &awssns.ListTagsForResourceInput{ResourceArn: aws.String(topicARN)})
	require.NoError(t, err)
	tagMap := map[string]string{}
	for _, tag := range tags.Tags {
		tagMap[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
	}
	assert.Equal(t, map[string]string{"env": "dev", "team": "core"}, tagMap)

	subs, err := snsClient.ListSubscriptionsByTopic(ctx, &awssns.ListSubscriptionsByTopicInput{TopicArn: aws.String(topicARN)})
	require.NoError(t, err)
	require.Len(t, subs.Subscriptions, 1)
	subAttrs, err := snsClient.GetSubscriptionAttributes(ctx, &awssns.GetSubscriptionAttributesInput{
		SubscriptionArn: subs.Subscriptions[0].SubscriptionArn,
	})
	require.NoError(t, err)
	assert.Equal(t, "true", subAttrs.Attributes["RawMessageDelivery"])

	policy, err := snsClient.GetDataProtectionPolicy(ctx, &awssns.GetDataProtectionPolicyInput{ResourceArn: aws.String(topicARN)})
	require.NoError(t, err)
	assert.JSONEq(t, `{"Version":"2021-06-01","Name":"updated","Statement":[]}`, aws.ToString(policy.DataProtectionPolicy))

	// Removing properties clears the values and the inline subscription.
	_, err = cf.UpdateStack(ctx, &awscf.UpdateStackInput{
		StackName:    aws.String("cfn-update-stack"),
		TemplateBody: aws.String(snsClearedPropertiesTemplate),
	})
	require.NoError(t, err)

	attrs, err = snsClient.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(topicARN)})
	require.NoError(t, err)
	assert.Equal(t, "", attrs.Attributes["DisplayName"])
	assert.Equal(t, "", attrs.Attributes["KmsMasterKeyId"])
	assert.Equal(t, "", attrs.Attributes["SignatureVersion"])
	assert.Equal(t, "PassThrough", attrs.Attributes["TracingConfig"])
	assert.Equal(t, "1", attrs.Attributes["SubscriptionsDeleted"], "removing the inline subscription updates the counter")

	tags, err = snsClient.ListTagsForResource(ctx, &awssns.ListTagsForResourceInput{ResourceArn: aws.String(topicARN)})
	require.NoError(t, err)
	assert.Empty(t, tags.Tags)

	subs, err = snsClient.ListSubscriptionsByTopic(ctx, &awssns.ListSubscriptionsByTopicInput{TopicArn: aws.String(topicARN)})
	require.NoError(t, err)
	assert.Empty(t, subs.Subscriptions)

	policy, err = snsClient.GetDataProtectionPolicy(ctx, &awssns.GetDataProtectionPolicyInput{ResourceArn: aws.String(topicARN)})
	require.NoError(t, err)
	assert.Equal(t, "", aws.ToString(policy.DataProtectionPolicy))
}

const snsFIFOTemplate = `{
  "AWSTemplateFormatVersion": "2010-09-09",
  "Resources": {
    "Topic": {
      "Type": "AWS::SNS::Topic",
      "Properties": {
        "TopicName": "cfn-fifo-topic.fifo",
        "FifoTopic": true,
        "ContentBasedDeduplication": true,
        "ArchivePolicy": {"MessageRetentionPeriod": "7"},
        "FifoThroughputScope": "Topic"
      }
    }
  }
}`

func TestCF_SNSTopicFIFOProperties(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	cf := newCFClient(t)
	snsClient := newSNSClient(t)

	_, err := cf.CreateStack(ctx, &awscf.CreateStackInput{
		StackName:    aws.String("cfn-fifo-stack"),
		TemplateBody: aws.String(snsFIFOTemplate),
	})
	require.NoError(t, err)

	topicARN := stackResourceID(t, cf, "cfn-fifo-stack", "Topic")
	attrs, err := snsClient.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(topicARN)})
	require.NoError(t, err)
	assert.Equal(t, "true", attrs.Attributes["FifoTopic"])
	assert.Equal(t, "true", attrs.Attributes["ContentBasedDeduplication"])
	assert.JSONEq(t, `{"MessageRetentionPeriod":"7"}`, attrs.Attributes["ArchivePolicy"])
	assert.Equal(t, "Topic", attrs.Attributes["FifoThroughputScope"])
	_, ok := attrs.Attributes["TracingConfig"]
	assert.False(t, ok, "TracingConfig is only supported on standard topics")
}

// stackResourceID returns the physical ID of a logical resource in a stack.
func stackResourceID(t *testing.T, cf *awscf.Client, stack, logical string) string {
	t.Helper()
	out, err := cf.DescribeStackResources(context.Background(), &awscf.DescribeStackResourcesInput{
		StackName: aws.String(stack),
	})
	require.NoError(t, err)
	for _, resource := range out.StackResources {
		if aws.ToString(resource.LogicalResourceId) == logical {
			return aws.ToString(resource.PhysicalResourceId)
		}
	}
	t.Fatalf("resource %s not found in stack %s", logical, stack)
	return ""
}
