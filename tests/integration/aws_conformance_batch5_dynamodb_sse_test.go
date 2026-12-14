package integration_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsdynamo "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamotypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatch5_DynamoDBSSE(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	ddb := newDynamoClient(t)
	kmsClient := newKMSClient(t)

	key, err := kmsClient.CreateKey(ctx, &kms.CreateKeyInput{Description: aws.String("batch5-ddb")})
	require.NoError(t, err)
	keyARN := aws.ToString(key.KeyMetadata.Arn)

	created, err := ddb.CreateTable(ctx, &awsdynamo.CreateTableInput{
		TableName: aws.String("batch5-encrypted"),
		KeySchema: []dynamotypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: dynamotypes.KeyTypeHash}},
		AttributeDefinitions: []dynamotypes.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: dynamotypes.ScalarAttributeTypeS},
		},
		BillingMode: dynamotypes.BillingModePayPerRequest,
		SSESpecification: &dynamotypes.SSESpecification{
			Enabled:        aws.Bool(true),
			SSEType:        dynamotypes.SSETypeKms,
			KMSMasterKeyId: aws.String(keyARN),
		},
	})
	require.NoError(t, err)
	sse := created.TableDescription.SSEDescription
	require.NotNil(t, sse)
	assert.Equal(t, dynamotypes.SSEStatusEnabled, sse.Status)
	assert.Equal(t, dynamotypes.SSETypeKms, sse.SSEType)
	assert.Equal(t, keyARN, aws.ToString(sse.KMSMasterKeyArn))

	desc, err := ddb.DescribeTable(ctx, &awsdynamo.DescribeTableInput{TableName: aws.String("batch5-encrypted")})
	require.NoError(t, err)
	require.NotNil(t, desc.Table.SSEDescription)
	assert.Equal(t, keyARN, aws.ToString(desc.Table.SSEDescription.KMSMasterKeyArn))

	// A second key replaces the description on UpdateTable.
	key2, err := kmsClient.CreateKey(ctx, &kms.CreateKeyInput{Description: aws.String("batch5-ddb-2")})
	require.NoError(t, err)
	keyARN2 := aws.ToString(key2.KeyMetadata.Arn)
	_, err = ddb.UpdateTable(ctx, &awsdynamo.UpdateTableInput{
		TableName: aws.String("batch5-encrypted"),
		SSESpecification: &dynamotypes.SSESpecification{
			Enabled:        aws.Bool(true),
			SSEType:        dynamotypes.SSETypeKms,
			KMSMasterKeyId: aws.String(keyARN2),
		},
	})
	require.NoError(t, err)
	desc, err = ddb.DescribeTable(ctx, &awsdynamo.DescribeTableInput{TableName: aws.String("batch5-encrypted")})
	require.NoError(t, err)
	assert.Equal(t, keyARN2, aws.ToString(desc.Table.SSEDescription.KMSMasterKeyArn))

	// No specification on create means no SSEDescription.
	plain, err := ddb.CreateTable(ctx, &awsdynamo.CreateTableInput{
		TableName: aws.String("batch5-plain"),
		KeySchema: []dynamotypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: dynamotypes.KeyTypeHash}},
		AttributeDefinitions: []dynamotypes.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: dynamotypes.ScalarAttributeTypeS},
		},
		BillingMode: dynamotypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)
	assert.Nil(t, plain.TableDescription.SSEDescription)
}
