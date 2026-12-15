package iam_test

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsapigateway "github.com/aws/aws-sdk-go-v2/service/apigateway"
	awsapigatewaytypes "github.com/aws/aws-sdk-go-v2/service/apigateway/types"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awssm "github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	awsssm "github.com/aws/aws-sdk-go-v2/service/ssm"
	awsssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDefaultOffHostilePoliciesIgnored is the no-enforcement compatibility
// guard: identity, bucket, secret, parameter and KMS explicit-deny policies
// must have no effect while all enforcement flags remain at their defaults.
func TestDefaultOffHostilePoliciesIgnored(t *testing.T) {
	offEnv.reset(t)
	ctx := context.Background()
	root := offEnv.root(t)

	_, denied := offEnv.createUser(t, "off-hostile",
		inline("deny-all", policyDoc(statement("Deny", "*", "*"))))
	client := offEnv.clients(t, denied)

	// Identity policy deny is ignored.
	_, err := client.IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)

	// S3 bucket policy deny is ignored; the unconditional tagging count still
	// reflects stored object tags (default-off returnedOnlyIf parity).
	const bucket = "off-hostile-bucket"
	_, err = root.S3().CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	_, err = root.S3().PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("doc"),
		Body: strings.NewReader("off-hostile-body"), Tagging: aws.String("compat=1"),
	})
	require.NoError(t, err)
	_, err = root.S3().PutBucketPolicy(ctx, &awss3.PutBucketPolicyInput{
		Bucket: aws.String(bucket),
		Policy: aws.String(policyDoc(fmt.Sprintf(
			`{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::%s/*"}`, bucket))),
	})
	require.NoError(t, err)
	obj, err := client.S3().GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("doc"),
	})
	require.NoError(t, err)
	body, err := io.ReadAll(obj.Body)
	obj.Body.Close()
	require.NoError(t, err)
	assert.Equal(t, "off-hostile-body", string(body))
	require.NotNil(t, obj.TagCount, "default-off GetObject must keep the tagging count")
	assert.Equal(t, int32(1), *obj.TagCount)

	// Secrets Manager resource-policy deny is ignored.
	secretOut, err := root.Secrets().CreateSecret(ctx, &awssm.CreateSecretInput{
		Name: aws.String("off-hostile/secret"), SecretString: aws.String("off-hostile-secret"),
	})
	require.NoError(t, err)
	secretARN := aws.ToString(secretOut.ARN)
	_, err = root.Secrets().PutResourcePolicy(ctx, &awssm.PutResourcePolicyInput{
		SecretId: aws.String(secretARN),
		ResourcePolicy: aws.String(policyDoc(fmt.Sprintf(
			`{"Effect":"Deny","Principal":"*","Action":"secretsmanager:GetSecretValue","Resource":%q}`, secretARN))),
	})
	require.NoError(t, err)
	secret, err := client.Secrets().GetSecretValue(ctx, &awssm.GetSecretValueInput{
		SecretId: aws.String("off-hostile/secret"),
	})
	require.NoError(t, err)
	assert.Equal(t, "off-hostile-secret", aws.ToString(secret.SecretString))

	// SSM parameter resource-policy deny is ignored.
	_, err = root.SSM().PutParameter(ctx, &awsssm.PutParameterInput{
		Name: aws.String("/off-hostile/param"), Value: aws.String("off-hostile-param"),
		Type: awsssmtypes.ParameterTypeString, Overwrite: aws.Bool(true),
	})
	require.NoError(t, err)
	const paramARN = "arn:aws:ssm:us-east-1:000000000000:parameter/off-hostile/param"
	_, err = root.SSM().PutResourcePolicy(ctx, &awsssm.PutResourcePolicyInput{
		ResourceArn: aws.String(paramARN),
		Policy: aws.String(policyDoc(fmt.Sprintf(
			`{"Effect":"Deny","Principal":"*","Action":"ssm:GetParameter","Resource":%q}`, paramARN))),
	})
	require.NoError(t, err)
	param, err := client.SSM().GetParameter(ctx, &awsssm.GetParameterInput{Name: aws.String("/off-hostile/param")})
	require.NoError(t, err)
	require.NotNil(t, param.Parameter)
	assert.Equal(t, "off-hostile-param", aws.ToString(param.Parameter.Value))
}

// TestDefaultOffIntentionalCompatibilityContracts locks behavior changes that
// intentionally apply even with IAM enforcement off so they cannot drift
// silently.
func TestDefaultOffIntentionalCompatibilityContracts(t *testing.T) {
	offEnv.reset(t)
	ctx := context.Background()
	root := offEnv.root(t)

	t.Run("IAM ListPolicyVersions omits Document", func(t *testing.T) {
		out, err := root.IAM().CreatePolicy(ctx, &awsiam.CreatePolicyInput{
			PolicyName:     aws.String("off-compat-policy"),
			PolicyDocument: aws.String(allowPolicy("s3:GetObject", "*")),
		})
		require.NoError(t, err)
		policyARN := aws.ToString(out.Policy.Arn)
		versions, err := root.IAM().ListPolicyVersions(ctx, &awsiam.ListPolicyVersionsInput{
			PolicyArn: aws.String(policyARN),
		})
		require.NoError(t, err)
		require.NotEmpty(t, versions.Versions)
		for _, v := range versions.Versions {
			assert.Nil(t, v.Document, "ListPolicyVersions must never return Document")
		}
		version, err := root.IAM().GetPolicyVersion(ctx, &awsiam.GetPolicyVersionInput{
			PolicyArn: aws.String(policyARN), VersionId: versions.Versions[0].VersionId,
		})
		require.NoError(t, err)
		require.NotNil(t, version.PolicyVersion.Document)
		assert.Contains(t, *version.PolicyVersion.Document, "s3:GetObject")
	})

	t.Run("SSM path sorting and filter validation", func(t *testing.T) {
		for _, name := range []string{"/off-compat/b", "/off-compat/a"} {
			_, err := root.SSM().PutParameter(ctx, &awsssm.PutParameterInput{
				Name: aws.String(name), Value: aws.String("v"), Type: awsssmtypes.ParameterTypeString,
				Overwrite: aws.Bool(true),
			})
			require.NoError(t, err)
		}
		listed, err := root.SSM().GetParametersByPath(ctx, &awsssm.GetParametersByPathInput{
			Path: aws.String("/off-compat/"), Recursive: aws.Bool(true),
		})
		require.NoError(t, err)
		var names []string
		for _, p := range listed.Parameters {
			names = append(names, aws.ToString(p.Name))
		}
		require.Equal(t, []string{"/off-compat/a", "/off-compat/b"}, names)

		_, err = root.SSM().GetParametersByPath(ctx, &awsssm.GetParametersByPathInput{
			Path: aws.String("/off-compat/"), Recursive: aws.Bool(false),
			ParameterFilters: []awsssmtypes.ParameterStringFilter{{
				Key: aws.String("Tier"), Option: aws.String("Equals"), Values: []string{"Advanced"},
			}},
		})
		requireAPIError(t, err, 400, "InvalidFilterKey")
	})

	t.Run("API Gateway persisted fields and domain normalization", func(t *testing.T) {
		apigw := root.APIGW()
		created, err := apigw.CreateRestApi(ctx, &awsapigateway.CreateRestApiInput{
			Name:                      aws.String("off-compat-api"),
			DisableExecuteApiEndpoint: true,
			EndpointConfiguration: &awsapigatewaytypes.EndpointConfiguration{
				Types: []awsapigatewaytypes.EndpointType{awsapigatewaytypes.EndpointTypeRegional},
			},
		})
		require.NoError(t, err)
		apiID := aws.ToString(created.Id)
		require.NotEmpty(t, apiID)
		assert.True(t, created.DisableExecuteApiEndpoint)
		require.NotNil(t, created.EndpointConfiguration)
		assert.Contains(t, created.EndpointConfiguration.Types, awsapigatewaytypes.EndpointTypeRegional)

		got, err := apigw.GetRestApi(ctx, &awsapigateway.GetRestApiInput{RestApiId: aws.String(apiID)})
		require.NoError(t, err)
		assert.True(t, got.DisableExecuteApiEndpoint)
		require.NotNil(t, got.EndpointConfiguration)
		assert.Contains(t, got.EndpointConfiguration.Types, awsapigatewaytypes.EndpointTypeRegional)

		_, err = apigw.CreateDomainName(ctx, &awsapigateway.CreateDomainNameInput{
			DomainName: aws.String("Off-Compat.Example.COM"),
		})
		require.NoError(t, err)
		domain, err := apigw.GetDomainName(ctx, &awsapigateway.GetDomainNameInput{
			DomainName: aws.String("off-compat.example.com"),
		})
		require.NoError(t, err)
		assert.Equal(t, "off-compat.example.com", aws.ToString(domain.DomainName))
	})

	t.Run("KMS provider key-policy check remains legacy enforced", func(t *testing.T) {
		// KMS key-policy evaluation is a provider-native legacy check (not gated
		// by aws_iam_enforcement); this locks its default-off behavior.
		keyOut, err := root.KMS().CreateKey(ctx, &awskms.CreateKeyInput{})
		require.NoError(t, err)
		keyID := aws.ToString(keyOut.KeyMetadata.KeyId)
		keyARN := aws.ToString(keyOut.KeyMetadata.Arn)
		plaintext := []byte("off-compat-plaintext")
		enc, err := root.KMS().Encrypt(ctx, &awskms.EncryptInput{
			KeyId: aws.String(keyID), Plaintext: plaintext,
		})
		require.NoError(t, err)
		dec, err := root.KMS().Decrypt(ctx, &awskms.DecryptInput{CiphertextBlob: enc.CiphertextBlob})
		require.NoError(t, err)
		assert.Equal(t, plaintext, dec.Plaintext)

		_, err = root.KMS().PutKeyPolicy(ctx, &awskms.PutKeyPolicyInput{
			KeyId: aws.String(keyID), PolicyName: aws.String("default"),
			Policy: aws.String(policyDoc(fmt.Sprintf(
				`{"Effect":"Deny","Principal":"*","Action":"kms:*","Resource":%q}`, keyARN))),
		})
		require.NoError(t, err)
		_, err = root.KMS().Encrypt(ctx, &awskms.EncryptInput{
			KeyId: aws.String(keyID), Plaintext: plaintext,
		})
		requireAPIError(t, err, 400, "AccessDeniedException", "kms:Encrypt")
	})
}
