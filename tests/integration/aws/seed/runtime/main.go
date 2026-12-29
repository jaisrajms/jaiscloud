// Command runtime injects runtime payloads outside Terraform for the seed
// fixture: an unmanaged S3 object, an unmanaged DynamoDB item, an SQS message,
// an unmanaged CloudWatch Logs stream, and log events on both streams.
package main

import (
	"context"
	"flag"
	"log"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	awscwltypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamotypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

func main() {
	endpoint := flag.String("endpoint", "http://localhost:4566", "emulator endpoint")
	region := flag.String("region", "us-east-1", "AWS region")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion(*region),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
	)
	if err != nil {
		log.Fatalf("load AWS config: %v", err)
	}

	s3c := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(*endpoint)
		o.UsePathStyle = true
	})
	if _, err := s3c.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String("jaiscloud-seed-bucket"),
		Key:    aws.String("runtime.txt"),
		Body:   strings.NewReader("runtime-payload"),
	}); err != nil {
		log.Fatalf("put runtime S3 object: %v", err)
	}

	ddb := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(*endpoint)
	})
	if _, err := ddb.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String("jaiscloud-seed-orders"),
		Item: map[string]dynamotypes.AttributeValue{
			"id": &dynamotypes.AttributeValueMemberS{Value: "runtime"},
			"v":  &dynamotypes.AttributeValueMemberS{Value: "drop"},
		},
	}); err != nil {
		log.Fatalf("put runtime DynamoDB item: %v", err)
	}

	sqsc := sqs.NewFromConfig(cfg, func(o *sqs.Options) {
		o.BaseEndpoint = aws.String(*endpoint)
	})
	q, err := sqsc.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("jaiscloud-seed-work")})
	if err != nil {
		log.Fatalf("get SQS queue URL: %v", err)
	}
	if _, err := sqsc.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:    q.QueueUrl,
		MessageBody: aws.String("runtime-message"),
	}); err != nil {
		log.Fatalf("send runtime SQS message: %v", err)
	}

	logs := cloudwatchlogs.NewFromConfig(cfg, func(o *cloudwatchlogs.Options) {
		o.BaseEndpoint = aws.String(*endpoint)
	})
	if _, err := logs.CreateLogStream(ctx, &cloudwatchlogs.CreateLogStreamInput{
		LogGroupName:  aws.String("/jaiscloud-seed/app"),
		LogStreamName: aws.String("runtime"),
	}); err != nil {
		log.Fatalf("create runtime log stream: %v", err)
	}
	now := time.Now().UnixMilli()
	for _, stream := range []string{"managed", "runtime"} {
		if _, err := logs.PutLogEvents(ctx, &cloudwatchlogs.PutLogEventsInput{
			LogGroupName:  aws.String("/jaiscloud-seed/app"),
			LogStreamName: aws.String(stream),
			LogEvents: []awscwltypes.InputLogEvent{{
				Timestamp: aws.Int64(now),
				Message:   aws.String("runtime-event-" + stream),
			}},
		}); err != nil {
			log.Fatalf("put runtime log event (%s): %v", stream, err)
		}
	}
}
