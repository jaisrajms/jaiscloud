package lambda_test

import (
	"context"
	"strings"
	"testing"

	"jaiscloud/internal/aws/provider/lambda"
	lambdaexec "jaiscloud/internal/executor/awslambda"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestUpdateFunctionConfigurationClearsDescription pins AC7: an explicit empty
// Description clears the field instead of being treated as "not supplied".
func TestUpdateFunctionConfigurationClearsDescription(t *testing.T) {
	p := lambda.NewWithLimits(store.NewMemoryResourceStore(), &lambdaexec.MockExecutor{}, lambdaexec.LambdaConfig{})

	_, err := p.CreateFunction(context.Background(), newRequest(map[string]any{
		"FunctionName": "clear-fn",
		"Runtime":      "provided",
		"Role":         "arn:aws:iam::000000000000:role/test",
		"Handler":      "main",
		"Description":  "initial description",
		"Code":         map[string]any{"ZipFile": ""},
	}))
	require.NoError(t, err)

	before, err := p.GetFunctionConfiguration(context.Background(), newRequest(map[string]any{
		"_function_name": "clear-fn",
	}))
	require.NoError(t, err)
	assert.Equal(t, "initial description", before.Data["Description"])

	_, err = p.UpdateFunctionConfiguration(context.Background(), newRequest(map[string]any{
		"_function_name": "clear-fn",
		"Description":    "",
	}))
	require.NoError(t, err)

	after, err := p.GetFunctionConfiguration(context.Background(), newRequest(map[string]any{
		"_function_name": "clear-fn",
	}))
	require.NoError(t, err)
	assert.Equal(t, "", after.Data["Description"], "an explicit empty Description must clear the field")

	// Emulator bookkeeping must never appear on the wire.
	for key := range after.Data {
		assert.False(t, strings.HasPrefix(key, "_"), "internal field leaked: %s", key)
	}
}

// TestUpdateAliasClearsDescription is the same contract for an alias.
func TestUpdateAliasClearsDescription(t *testing.T) {
	p := lambda.NewWithLimits(store.NewMemoryResourceStore(), &lambdaexec.MockExecutor{}, lambdaexec.LambdaConfig{})
	createFn(t, p, "alias-clear-fn", 3)

	_, err := p.CreateAlias(context.Background(), newRequest(map[string]any{
		"_function_name":  "alias-clear-fn",
		"Name":            "live",
		"FunctionVersion": "1",
		"Description":     "alias description",
	}))
	require.NoError(t, err)

	_, err = p.UpdateAlias(context.Background(), newRequest(map[string]any{
		"_function_name":  "alias-clear-fn",
		"_alias_name":     "live",
		"FunctionVersion": "1",
		"Description":     "",
	}))
	require.NoError(t, err)

	got, err := p.GetAlias(context.Background(), newRequest(map[string]any{
		"_function_name": "alias-clear-fn",
		"_alias_name":    "live",
	}))
	require.NoError(t, err)
	assert.Equal(t, "", got.Data["Description"])
}
