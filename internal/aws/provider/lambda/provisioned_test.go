package lambda_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/lambda"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func provisionedNR(params map[string]any) *model.NormalizedRequest {
	nr := newRequest(params)
	return nr
}

func TestCreateFunctionPublishReturnsAndListsVersion(t *testing.T) {
	ctx := context.Background()
	p := lambda.New(store.NewMemoryResourceStore())
	created, err := p.CreateFunction(ctx, newRequest(map[string]any{
		"FunctionName": "published",
		"Runtime":      "provided",
		"Role":         "arn:aws:iam::000000000000:role/test",
		"Handler":      "main",
		"Code":         testCodeParam(),
		"Publish":      true,
	}))
	require.NoError(t, err)
	assert.Equal(t, "1", created.Data["Version"])
	assert.Equal(t, "Zip", created.Data["PackageType"])

	listed, err := p.ListVersionsByFunction(ctx, newRequest(map[string]any{"_function_name": "published"}))
	require.NoError(t, err)
	versions, _ := listed.Data["Versions"].([]map[string]any)
	require.Len(t, versions, 2)
	assert.Equal(t, "$LATEST", versions[0]["Version"])
	assert.Equal(t, "1", versions[1]["Version"])
}

func TestProvisionedConcurrencyConfigLifecycle(t *testing.T) {
	ctx := context.Background()
	p := lambda.New(store.NewMemoryResourceStore())
	createFn(t, p, "fn", 3)

	// $LATEST is rejected.
	_, err := p.PutProvisionedConcurrencyConfig(ctx, provisionedNR(map[string]any{
		"_function_name":                  "fn",
		"Qualifier":                       "$LATEST",
		"ProvisionedConcurrentExecutions": float64(2),
	}))
	require.Error(t, err)
	pe, ok := err.(*model.ProviderError)
	require.True(t, ok)
	assert.Equal(t, "InvalidParameterValueException", pe.Code)

	// Publish a version and an alias to it.
	pub, err := p.PublishVersion(ctx, provisionedNR(map[string]any{"_function_name": "fn"}))
	require.NoError(t, err)
	version := pub.Data["Version"].(string)
	_, err = p.CreateAlias(ctx, provisionedNR(map[string]any{
		"_function_name":  "fn",
		"Name":            "live",
		"FunctionVersion": version,
	}))
	require.NoError(t, err)

	for _, qualifier := range []string{version, "live"} {
		put, err := p.PutProvisionedConcurrencyConfig(ctx, provisionedNR(map[string]any{
			"_function_name":                  "fn",
			"Qualifier":                       qualifier,
			"ProvisionedConcurrentExecutions": float64(5),
		}))
		require.NoError(t, err)
		assert.Equal(t, 202, put.HTTPStatus)
		assert.Equal(t, 5, put.Data["RequestedProvisionedConcurrentExecutions"])
		assert.Equal(t, 5, put.Data["AvailableProvisionedConcurrentExecutions"])
		assert.Equal(t, "READY", put.Data["Status"])

		get, err := p.GetProvisionedConcurrencyConfig(ctx, provisionedNR(map[string]any{
			"_function_name": "fn",
			"Qualifier":      qualifier,
		}))
		require.NoError(t, err)
		assert.Equal(t, 5, get.Data["RequestedProvisionedConcurrentExecutions"])
		assert.Equal(t, 5, get.Data["AvailableProvisionedConcurrentExecutions"])
		assert.Equal(t, 5, get.Data["AllocatedProvisionedConcurrentExecutions"])
		assert.Equal(t, "READY", get.Data["Status"])
		assert.NotEmpty(t, get.Data["LastModified"])
	}

	list, err := p.ListProvisionedConcurrencyConfigs(ctx, provisionedNR(map[string]any{
		"_function_name": "fn",
		"List":           "ALL",
	}))
	require.NoError(t, err)
	configs, _ := list.Data["ProvisionedConcurrencyConfigs"].([]map[string]any)
	assert.Len(t, configs, 2)

	del, err := p.DeleteProvisionedConcurrencyConfig(ctx, provisionedNR(map[string]any{
		"_function_name": "fn",
		"Qualifier":      "live",
	}))
	require.NoError(t, err)
	assert.Equal(t, 204, del.HTTPStatus)

	_, err = p.GetProvisionedConcurrencyConfig(ctx, provisionedNR(map[string]any{
		"_function_name": "fn",
		"Qualifier":      "live",
	}))
	require.Error(t, err)
	pe, ok = err.(*model.ProviderError)
	require.True(t, ok)
	assert.Equal(t, "ProvisionedConcurrencyConfigNotFoundException", pe.Code)

	// Missing function and missing qualifier are ResourceNotFound.
	_, err = p.GetProvisionedConcurrencyConfig(ctx, provisionedNR(map[string]any{
		"_function_name": "missing",
		"Qualifier":      version,
	}))
	require.Error(t, err)
	pe, _ = err.(*model.ProviderError)
	assert.Equal(t, "ResourceNotFoundException", pe.Code)

	_, err = p.GetProvisionedConcurrencyConfig(ctx, provisionedNR(map[string]any{
		"_function_name": "fn",
		"Qualifier":      "nope",
	}))
	require.Error(t, err)
	pe, _ = err.(*model.ProviderError)
	assert.Equal(t, "ResourceNotFoundException", pe.Code)
}
