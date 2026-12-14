package roundtrip

import (
	awsdynamo "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	awsecr "github.com/aws/aws-sdk-go-v2/service/ecr"
	awseb "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	awssm "github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	sqssvc "github.com/aws/aws-sdk-go-v2/service/sqs"
	awsssm "github.com/aws/aws-sdk-go-v2/service/ssm"
)

func sqsCreateQueueInput() any { return &sqssvc.CreateQueueInput{} }
func sqsGetQueueAttributesOutput() any {
	return &sqssvc.GetQueueAttributesOutput{}
}
func snsCreateTopicInput() any { return &awssns.CreateTopicInput{} }
func snsGetTopicAttributesOutput() any {
	return &awssns.GetTopicAttributesOutput{}
}
func ssmPutParameterInput() any   { return &awsssm.PutParameterInput{} }
func ssmGetParameterOutput() any  { return &awsssm.GetParameterOutput{} }
func smCreateSecretInput() any    { return &awssm.CreateSecretInput{} }
func smDescribeSecretOutput() any { return &awssm.DescribeSecretOutput{} }
func eventsCreateEventBusInput() any {
	return &awseb.CreateEventBusInput{}
}
func eventsDescribeEventBusOutput() any { return &awseb.DescribeEventBusOutput{} }
func eventsPutRuleInput() any           { return &awseb.PutRuleInput{} }
func eventsDescribeRuleOutput() any     { return &awseb.DescribeRuleOutput{} }
func kmsCreateKeyInput() any            { return &awskms.CreateKeyInput{} }
func kmsDescribeKeyOutput() any         { return &awskms.DescribeKeyOutput{} }
func ecrCreateRepositoryInput() any     { return &awsecr.CreateRepositoryInput{} }
func ecrDescribeRepositoriesOutput() any {
	return &awsecr.DescribeRepositoriesOutput{}
}
func iamCreateRoleInput() any        { return &awsiam.CreateRoleInput{} }
func iamGetRoleOutput() any          { return &awsiam.GetRoleOutput{} }
func dynamoCreateTableInput() any    { return &awsdynamo.CreateTableInput{} }
func dynamoDescribeTableOutput() any { return &awsdynamo.DescribeTableOutput{} }
