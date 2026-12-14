package lambda_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/lambda"
	lambdaexec "jaiscloud/internal/executor/awslambda"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func lambdaErr(t *testing.T, fn func(context.Context, *model.NormalizedRequest) (*model.ProviderResponse, error), params map[string]any) *model.ProviderError {
	t.Helper()
	_, err := fn(context.Background(), newRequest(params))
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	return perr
}

// TestLambdaNotFoundIs404 pins the AWS status for a missing Lambda resource.
// The shared store helper answers 400; Lambda answers 404.
func TestLambdaNotFoundIs404(t *testing.T) {
	p := lambda.NewWithLimits(store.NewMemoryResourceStore(), &lambdaexec.MockExecutor{}, lambdaexec.LambdaConfig{})

	cases := []struct {
		name   string
		fn     func(context.Context, *model.NormalizedRequest) (*model.ProviderResponse, error)
		params map[string]any
	}{
		{"GetFunction", p.GetFunction, map[string]any{"_function_name": "absent"}},
		{"GetFunctionConfiguration", p.GetFunctionConfiguration, map[string]any{"_function_name": "absent"}},
		{"GetPolicy", p.GetPolicy, map[string]any{"_function_name": "absent"}},
		{"GetFunctionConcurrency", p.GetFunctionConcurrency, map[string]any{"_function_name": "absent"}},
		{"GetAlias", p.GetAlias, map[string]any{"_function_name": "absent", "_alias_name": "live"}},
		{"GetFunctionUrlConfig", p.GetFunctionUrlConfig, map[string]any{"_function_name": "absent"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			perr := lambdaErr(t, tc.fn, tc.params)
			assert.Equal(t, "ResourceNotFoundException", perr.Code)
			assert.Equal(t, 404, perr.HTTPStatus, "AWS returns 404 for Lambda ResourceNotFoundException")
		})
	}
}
