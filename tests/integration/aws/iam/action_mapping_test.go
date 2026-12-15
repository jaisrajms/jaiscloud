package iam_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatchOperationsUseSingleItemPermissions(t *testing.T) {
	t.Run("SQS", func(t *testing.T) {
		hardEnv.reset(t)
		ctx := context.Background()
		root := hardEnv.root(t)

		queueOut, err := root.SQS().CreateQueue(ctx, &awssqs.CreateQueueInput{
			QueueName: aws.String("batch-auth-queue"),
		})
		require.NoError(t, err)
		queueURL := aws.ToString(queueOut.QueueUrl)

		batchInput := func() *awssqs.SendMessageBatchInput {
			return &awssqs.SendMessageBatchInput{
				QueueUrl: aws.String(queueURL),
				Entries: []sqstypes.SendMessageBatchRequestEntry{{
					Id:          aws.String("one"),
					MessageBody: aws.String("hello"),
				}},
			}
		}

		_, sendAllowed := hardEnv.createUser(t, "sqs-batch-send",
			inline("allow-send", allowPolicy("sqs:SendMessage", "*")))
		sent, err := hardEnv.clients(t, sendAllowed).SQS().SendMessageBatch(ctx, batchInput())
		require.NoError(t, err)
		require.Len(t, sent.Successful, 1)
		assert.Equal(t, "one", aws.ToString(sent.Successful[0].Id))

		// SendMessageBatch is not an IAM action; naming it in a policy grants nothing.
		_, batchNamed := hardEnv.createUser(t, "sqs-batch-named",
			inline("allow-batch-name", allowPolicy("sqs:SendMessageBatch", "*")))
		_, err = hardEnv.clients(t, batchNamed).SQS().SendMessageBatch(ctx, batchInput())
		requireAPIError(t, err, 400, "AccessDeniedException", "not authorized")
	})

	t.Run("SNS", func(t *testing.T) {
		hardEnv.reset(t)
		ctx := context.Background()
		root := hardEnv.root(t)

		topicOut, err := root.SNS().CreateTopic(ctx, &awssns.CreateTopicInput{
			Name: aws.String("batch-auth-topic"),
		})
		require.NoError(t, err)
		topicARN := aws.ToString(topicOut.TopicArn)

		// Delegate to the account root so identity policies and explicit denies
		// decide whether PublishBatch is authorized.
		_, err = root.SNS().SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
			TopicArn:      aws.String(topicARN),
			AttributeName: aws.String("Policy"),
			AttributeValue: aws.String(policyDoc(fmt.Sprintf(
				`{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"sns:Publish","Resource":%q}`,
				topicARN))),
		})
		require.NoError(t, err)

		batchInput := func() *awssns.PublishBatchInput {
			return &awssns.PublishBatchInput{
				TopicArn: aws.String(topicARN),
				PublishBatchRequestEntries: []snstypes.PublishBatchRequestEntry{{
					Id:      aws.String("one"),
					Message: aws.String("hello"),
				}},
			}
		}

		_, publishAllowed := hardEnv.createUser(t, "sns-batch-publish",
			inline("allow-publish", allowPolicy("sns:Publish", "*")))
		published, err := hardEnv.clients(t, publishAllowed).SNS().PublishBatch(ctx, batchInput())
		require.NoError(t, err)
		require.Len(t, published.Successful, 1)
		assert.Equal(t, "one", aws.ToString(published.Successful[0].Id))

		// PublishBatch is not an IAM action; it is authorized as sns:Publish and
		// a policy naming only PublishBatch grants nothing.
		_, batchNamed := hardEnv.createUser(t, "sns-batch-named",
			inline("allow-batch-name", allowPolicy("sns:PublishBatch", "*")))
		_, err = hardEnv.clients(t, batchNamed).SNS().PublishBatch(ctx, batchInput())
		requireAPIError(t, err, 403, "AuthorizationError", "sns:Publish", "not authorized")
	})
}
