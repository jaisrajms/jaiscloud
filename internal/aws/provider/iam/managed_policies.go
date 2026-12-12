// AWS-managed policy ARNs use the global `::aws:` account (not a customer
// account) and are intentionally static constants.
// nolint:hardcoded-arn

package iam

import (
	"crypto/md5"
	"encoding/hex"
	"strings"
	"time"
)

// awsManagedPolicy is one entry in the AWS-managed policy catalog. The catalog
// is reference data: every account sees it, no account owns it, and it is not
// part of the resource store or an export snapshot.
type awsManagedPolicy struct {
	ARN              string
	PolicyName       string
	Description      string
	Document         string
	DefaultVersionID string
	Attachable       bool
}

const managedPolicyDocument = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`

var awsManagedPolicyCatalog = []awsManagedPolicy{
	{ARN: "arn:aws:iam::aws:policy/AdministratorAccess", PolicyName: "AdministratorAccess", Description: "Provides full access to AWS services and resources."},
	{ARN: "arn:aws:iam::aws:policy/ReadOnlyAccess", PolicyName: "ReadOnlyAccess", Description: "Provides read-only access to AWS services and resources."},
	{ARN: "arn:aws:iam::aws:policy/PowerUserAccess", PolicyName: "PowerUserAccess", Description: "Provides full access to AWS services and resources, but does not allow management of users and groups."},
	{ARN: "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole", PolicyName: "AWSLambdaBasicExecutionRole", Description: "Provides write permissions to CloudWatch Logs."},
	{ARN: "arn:aws:iam::aws:policy/service-role/AWSLambdaVPCAccessExecutionRole", PolicyName: "AWSLambdaVPCAccessExecutionRole", Description: "Provides minimum permissions for a Lambda function to execute while accessing a resource within a VPC."},
	{ARN: "arn:aws:iam::aws:policy/AmazonS3FullAccess", PolicyName: "AmazonS3FullAccess", Description: "Provides full access to all buckets via the AWS Management Console."},
	{ARN: "arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess", PolicyName: "AmazonS3ReadOnlyAccess", Description: "Provides read-only access to all buckets via the AWS Management Console."},
	{ARN: "arn:aws:iam::aws:policy/AmazonDynamoDBFullAccess", PolicyName: "AmazonDynamoDBFullAccess", Description: "Provides full access to Amazon DynamoDB."},
	{ARN: "arn:aws:iam::aws:policy/AmazonSQSFullAccess", PolicyName: "AmazonSQSFullAccess", Description: "Provides full access to Amazon SQS via the AWS Management Console."},
	{ARN: "arn:aws:iam::aws:policy/AmazonSNSFullAccess", PolicyName: "AmazonSNSFullAccess", Description: "Provides full access to Amazon SNS via the AWS Management Console."},
	{ARN: "arn:aws:iam::aws:policy/CloudWatchLogsFullAccess", PolicyName: "CloudWatchLogsFullAccess", Description: "Provides full access to CloudWatch Logs."},
	{ARN: "arn:aws:iam::aws:policy/AmazonEC2FullAccess", PolicyName: "AmazonEC2FullAccess", Description: "Provides full access to Amazon EC2 via the AWS Management Console."},
	{ARN: "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy", PolicyName: "AmazonECSTaskExecutionRolePolicy", Description: "Provides access to AWS services required by Amazon ECS task execution."},
	{ARN: "arn:aws:iam::aws:policy/AmazonRDSFullAccess", PolicyName: "AmazonRDSFullAccess", Description: "Provides full access to Amazon RDS via the AWS Management Console."},
	{ARN: "arn:aws:iam::aws:policy/IAMFullAccess", PolicyName: "IAMFullAccess", Description: "Provides full access to IAM via the AWS Management Console."},
	{ARN: "arn:aws:iam::aws:policy/IAMReadOnlyAccess", PolicyName: "IAMReadOnlyAccess", Description: "Provides read-only access to IAM via the AWS Management Console."},
	{ARN: "arn:aws:iam::aws:policy/AmazonAthenaFullAccess", PolicyName: "AmazonAthenaFullAccess", Description: "Provides full access to Amazon Athena."},
	{ARN: "arn:aws:iam::aws:policy/service-role/AmazonElasticMapReduceforEC2Role", PolicyName: "AmazonElasticMapReduceforEC2Role", Description: "Provides access to Amazon EMR for EC2 role."},
	{ARN: "arn:aws:iam::aws:policy/service-role/AmazonElasticMapReduceRole", PolicyName: "AmazonElasticMapReduceRole", Description: "Provides access to Amazon EMR."},
	{ARN: "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole", PolicyName: "AWSGlueServiceRole", Description: "Provides access to AWS Glue."},
}

var awsManagedPolicyByARN = func() map[string]awsManagedPolicy {
	m := make(map[string]awsManagedPolicy, len(awsManagedPolicyCatalog))
	for _, p := range awsManagedPolicyCatalog {
		if p.Document == "" {
			p.Document = managedPolicyDocument
		}
		if p.DefaultVersionID == "" {
			p.DefaultVersionID = "v1"
		}
		if p.ARN != "" {
			p.Attachable = true
		}
		m[p.ARN] = p
		m[strings.ToLower(p.ARN)] = p
	}
	return m
}()

func lookupManagedPolicy(arn string) (awsManagedPolicy, bool) {
	p, ok := awsManagedPolicyByARN[arn]
	if ok {
		return p, true
	}
	p, ok = awsManagedPolicyByARN[strings.ToLower(arn)]
	return p, ok
}

func isAWSManagedPolicyARN(arn string) bool {
	// Partitions vary (aws, aws-cn, aws-us-gov); the owner slot is always the
	// literal "aws".
	return strings.Contains(arn, ":iam::aws:policy/")
}

func managedPolicyID(arn string) string {
	sum := md5.Sum([]byte(arn)) //nolint:gosec // stable display id, not security
	return "ANPA" + strings.ToUpper(hex.EncodeToString(sum[:8]))
}

func managedPolicyPath(arn string) string {
	const marker = ":policy/"
	i := strings.Index(arn, marker)
	if i < 0 {
		return "/"
	}
	rest := arn[i+len(marker):]
	if j := strings.LastIndexByte(rest, '/'); j >= 0 {
		return "/" + rest[:j+1]
	}
	return "/"
}

var awsManagedPolicyCreateDate = time.Date(2015, time.February, 6, 0, 0, 0, 0, time.UTC)

func managedPolicyWire(def awsManagedPolicy, attachmentCount int) map[string]any {
	return map[string]any{
		"PolicyName":       def.PolicyName,
		"PolicyId":         managedPolicyID(def.ARN),
		"Arn":              def.ARN,
		"Path":             managedPolicyPath(def.ARN),
		"Description":      def.Description,
		"AttachmentCount":  attachmentCount,
		"DefaultVersionId": def.DefaultVersionID,
		"CreateDate":       awsManagedPolicyCreateDate.Format(time.RFC3339),
		"UpdateDate":       awsManagedPolicyCreateDate.Format(time.RFC3339),
	}
}

func managedPolicyVersionWire(def awsManagedPolicy) map[string]any {
	return map[string]any{
		"Document":         def.Document,
		"VersionId":        def.DefaultVersionID,
		"IsDefaultVersion": true,
		"CreateDate":       awsManagedPolicyCreateDate.Format(time.RFC3339),
	}
}
