package secret_test

import (
	"context"
	"strings"
	"testing"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSecretResolvesEverySecretIDForm proves that a created secret can be read
// back through every SecretId form AWS accepts: the bare name, the returned full
// ARN (which carries the random suffix), the partial ARN without the suffix, and
// the ARN name segment on its own.
func TestSecretResolvesEverySecretIDForm(t *testing.T) {
	p := newSecretProvider(t)
	routes := p.Routes()

	created := callSecret(t, routes, "CreateSecret", map[string]any{
		"Name":         "service/db",
		"SecretString": "hunter2",
	})
	fullARN := created["ARN"].(string)
	require.True(t, strings.HasPrefix(fullARN,
		"arn:aws:secretsmanager:us-east-1:000000000000:secret:service/db-"), fullARN)
	partialARN := "arn:aws:secretsmanager:us-east-1:000000000000:secret:service/db"
	arnName := strings.TrimPrefix(fullARN, "arn:aws:secretsmanager:us-east-1:000000000000:secret:")

	forms := map[string]string{
		"name":        "service/db",
		"full arn":    fullARN,
		"partial arn": partialARN,
		"arn name":    arnName,
	}
	for label, id := range forms {
		t.Run(label, func(t *testing.T) {
			desc := callSecret(t, routes, "DescribeSecret", map[string]any{"SecretId": id})
			assert.Equal(t, fullARN, desc["ARN"])
			value := callSecret(t, routes, "GetSecretValue", map[string]any{"SecretId": id})
			assert.Equal(t, "hunter2", value["SecretString"])
		})
	}
}

func TestSecretARNFromAnotherAccountOrRegionIsNotFound(t *testing.T) {
	p := newSecretProvider(t)
	routes := p.Routes()
	callSecret(t, routes, "CreateSecret", map[string]any{"Name": "regional", "SecretString": "v"})

	// A same-named secret in another account must not resolve.
	perr := secretErr(t, routes, "GetSecretValue", map[string]any{
		"SecretId": "arn:aws:secretsmanager:us-east-1:111111111111:secret:regional",
	})
	assert.Equal(t, "ResourceNotFoundException", perr.Code)
	assert.Equal(t, 400, perr.HTTPStatus)

	// AWS Secrets Manager is regional; an ARN for another region is not found.
	perr = secretErr(t, routes, "GetSecretValue", map[string]any{
		"SecretId": "arn:aws:secretsmanager:eu-west-1:000000000000:secret:regional",
	})
	assert.Equal(t, "ResourceNotFoundException", perr.Code)
	assert.Equal(t, 400, perr.HTTPStatus)
}

func TestSecretUnknownARNIsNotFound(t *testing.T) {
	p := newSecretProvider(t)
	routes := p.Routes()
	perr := secretErr(t, routes, "DescribeSecret", map[string]any{
		"SecretId": "arn:aws:secretsmanager:us-east-1:000000000000:secret:absent-AbCdEf",
	})
	assert.Equal(t, "ResourceNotFoundException", perr.Code)
}

// TestSecretSameNameInTwoRegions proves that secret names are region-scoped,
// as in AWS: the same name in another region is a different secret.
func TestSecretSameNameInTwoRegions(t *testing.T) {
	p := newSecretProvider(t)
	routes := p.Routes()

	callSecretInRegion(t, routes, "us-east-1", "CreateSecret", map[string]any{
		"Name": "shared", "SecretString": "east",
	})
	west := callSecretInRegion(t, routes, "eu-west-1", "CreateSecret", map[string]any{
		"Name": "shared", "SecretString": "west",
	})
	assert.Contains(t, west["ARN"], ":eu-west-1:")

	eastValue := callSecretInRegion(t, routes, "us-east-1", "GetSecretValue", map[string]any{"SecretId": "shared"})
	westValue := callSecretInRegion(t, routes, "eu-west-1", "GetSecretValue", map[string]any{"SecretId": "shared"})
	assert.Equal(t, "east", eastValue["SecretString"])
	assert.Equal(t, "west", westValue["SecretString"])
}

func callSecretInRegion(t *testing.T, routes map[string]provider.HandlerFunc, region, action string, params map[string]any) map[string]any {
	t.Helper()
	nr := snr(params)
	nr.Region = region
	nr.ResourceID = func(_, name string) string {
		return "arn:aws:secretsmanager:" + region + ":000000000000:secret:" + name
	}
	resp, err := routes["Secret."+action](context.Background(), nr)
	require.NoError(t, err)
	return resp.Data
}

func secretErr(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) *model.ProviderError {
	t.Helper()
	_, err := routes["Secret."+action](context.Background(), snr(params))
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	return perr
}
