package gateway

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/cloudformation"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/aws/aws-sdk-go/service/ec2"
	"github.com/aws/aws-sdk-go/service/kinesis"
	"github.com/aws/aws-sdk-go/service/kms"
	"github.com/aws/aws-sdk-go/service/lambda"
	"github.com/aws/aws-sdk-go/service/route53"
	awss3 "github.com/aws/aws-sdk-go/service/s3"
	"github.com/aws/aws-sdk-go/service/sqs"
	"github.com/aws/aws-sdk-go/service/sts"

	stsprovider "jaiscloud/internal/aws/sts"
	"jaiscloud/internal/store"
)

func sigv4V1Session(endpoint, key, secret string) *session.Session {
	return session.Must(session.NewSession(&aws.Config{
		Region:           aws.String("us-east-1"),
		Endpoint:         aws.String(endpoint),
		Credentials:      credentials.NewStaticCredentials(key, secret, ""),
		DisableSSL:       aws.Bool(true),
		S3ForcePathStyle: aws.Bool(true),
	}))
}

func sigv4V1ErrorCode(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		t.Fatal("expected AWS error, got nil")
	}
	var aerr awserr.Error
	if !errors.As(err, &aerr) {
		t.Fatalf("error %v is not an awserr.Error", err)
	}
	return aerr.Code()
}

func TestAWSSigV4SDKv1ProtocolFamilies(t *testing.T) {
	srv := newSigV4Server(t, store.NewMemoryResourceStore(), stsprovider.NewMemorySessionStore())
	ctx := context.Background()
	good := sigv4V1Session(srv.URL, "test", "test")
	bad := sigv4V1Session(srv.URL, "test", "wrong")

	t.Run("sqs", func(t *testing.T) {
		if _, err := sqs.New(good).ListQueuesWithContext(ctx, &sqs.ListQueuesInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		_, err := sqs.New(bad).ListQueuesWithContext(ctx, &sqs.ListQueuesInput{})
		if code := sigv4V1ErrorCode(t, err); code != "InvalidSignatureException" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})
	t.Run("sts query", func(t *testing.T) {
		out, err := sts.New(good).GetCallerIdentityWithContext(ctx, &sts.GetCallerIdentityInput{})
		if err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		if aws.StringValue(out.Account) != "000000000000" {
			t.Fatalf("account = %q", aws.StringValue(out.Account))
		}
		_, err = sts.New(bad).GetCallerIdentityWithContext(ctx, &sts.GetCallerIdentityInput{})
		if code := sigv4V1ErrorCode(t, err); code != "SignatureDoesNotMatch" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})
	t.Run("dynamodb json target", func(t *testing.T) {
		if _, err := dynamodb.New(good).ListTablesWithContext(ctx, &dynamodb.ListTablesInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		_, err := dynamodb.New(bad).ListTablesWithContext(ctx, &dynamodb.ListTablesInput{})
		if code := sigv4V1ErrorCode(t, err); code != "InvalidSignatureException" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})
	t.Run("kinesis json target", func(t *testing.T) {
		if _, err := kinesis.New(good).ListStreamsWithContext(ctx, &kinesis.ListStreamsInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		_, err := kinesis.New(bad).ListStreamsWithContext(ctx, &kinesis.ListStreamsInput{})
		if code := sigv4V1ErrorCode(t, err); code != "InvalidSignatureException" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})
	t.Run("kms json target", func(t *testing.T) {
		if _, err := kms.New(good).ListKeysWithContext(ctx, &kms.ListKeysInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		_, err := kms.New(bad).ListKeysWithContext(ctx, &kms.ListKeysInput{})
		if code := sigv4V1ErrorCode(t, err); code != "InvalidSignatureException" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})
	t.Run("lambda rest json", func(t *testing.T) {
		if _, err := lambda.New(good).ListFunctionsWithContext(ctx, &lambda.ListFunctionsInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		_, err := lambda.New(bad).ListFunctionsWithContext(ctx, &lambda.ListFunctionsInput{})
		if code := sigv4V1ErrorCode(t, err); code != "InvalidSignatureException" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})
	t.Run("cloudformation query", func(t *testing.T) {
		if _, err := cloudformation.New(good).DescribeStacksWithContext(ctx, &cloudformation.DescribeStacksInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		_, err := cloudformation.New(bad).DescribeStacksWithContext(ctx, &cloudformation.DescribeStacksInput{})
		if code := sigv4V1ErrorCode(t, err); code != "SignatureDoesNotMatch" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})
	t.Run("s3 put object", func(t *testing.T) {
		payload := []byte("streamed object body")
		_, err := awss3.New(good).PutObjectWithContext(ctx, &awss3.PutObjectInput{
			Bucket: aws.String("bucket"), Key: aws.String("key"), Body: bytes.NewReader(payload),
		})
		if err != nil {
			t.Fatalf("correct secret PutObject failed: %v", err)
		}
		_, err = awss3.New(bad).PutObjectWithContext(ctx, &awss3.PutObjectInput{
			Bucket: aws.String("bucket"), Key: aws.String("key"), Body: bytes.NewReader(payload),
		})
		if code := sigv4V1ErrorCode(t, err); code != "SignatureDoesNotMatch" {
			t.Fatalf("wrong secret PutObject code = %q", code)
		}
	})
	t.Run("route53 rest xml", func(t *testing.T) {
		if _, err := route53.New(good).ListHostedZonesWithContext(ctx, &route53.ListHostedZonesInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		_, err := route53.New(bad).ListHostedZonesWithContext(ctx, &route53.ListHostedZonesInput{})
		if code := sigv4V1ErrorCode(t, err); code != "SignatureDoesNotMatch" {
			t.Fatalf("wrong secret code = %q", code)
		}
	})
	t.Run("ec2 query", func(t *testing.T) {
		if _, err := ec2.New(good).DescribeInstancesWithContext(ctx, &ec2.DescribeInstancesInput{}); err != nil {
			t.Fatalf("correct secret failed: %v", err)
		}
		_, err := ec2.New(bad).DescribeInstancesWithContext(ctx, &ec2.DescribeInstancesInput{})
		if code := sigv4V1ErrorCode(t, err); code != "SignatureDoesNotMatch" {
			t.Fatalf("wrong secret code = %q", code)
		}
		unknown := sigv4V1Session(srv.URL, "AKIAUNKNOWNACCESSKEY", "wrong")
		_, err = ec2.New(unknown).DescribeInstancesWithContext(ctx, &ec2.DescribeInstancesInput{})
		if code := sigv4V1ErrorCode(t, err); code != "AuthFailure" {
			t.Fatalf("unknown key code = %q", code)
		}
	})
}
