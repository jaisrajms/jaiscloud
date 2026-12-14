package lambda_test

import (
	"context"
	"encoding/json"
	"testing"

	"jaiscloud/internal/aws/provider/lambda"
	lambdaexec "jaiscloud/internal/executor/awslambda"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAddPermissionAcceptsEveryFunctionReference pins the FunctionName forms
// Lambda accepts for a permission: bare name, name:qualifier, partial ARN and
// full ARN with or without a qualifier. None may be treated as a distinct
// function.
func TestAddPermissionAcceptsEveryFunctionReference(t *testing.T) {
	p := lambda.NewWithLimits(store.NewMemoryResourceStore(), &lambdaexec.MockExecutor{}, lambdaexec.LambdaConfig{})
	createFn(t, p, "ref-fn", 3)

	forms := map[string]string{
		"bare":           "ref-fn",
		"name-qualifier": "ref-fn:prod",
		"partial-arn":    "000000000000:function:ref-fn",
		"full-arn":       "arn:aws:lambda:us-east-1:000000000000:function:ref-fn",
		"arn-qualifier":  "arn:aws:lambda:us-east-1:000000000000:function:ref-fn:v2",
	}
	for label, ref := range forms {
		t.Run(label, func(t *testing.T) {
			resp, err := p.AddPermission(context.Background(), newRequest(map[string]any{
				"_function_name": ref,
				"StatementId":    label,
				"Principal":      "sns.amazonaws.com",
				"Action":         "lambda:InvokeFunction",
			}))
			require.NoError(t, err, "FunctionName form %q must resolve", ref)
			assert.Equal(t, 201, resp.HTTPStatus)
		})
	}
}

func TestAddPermissionDuplicateStatementIDConflicts(t *testing.T) {
	p := lambda.NewWithLimits(store.NewMemoryResourceStore(), &lambdaexec.MockExecutor{}, lambdaexec.LambdaConfig{})
	createFn(t, p, "dup-fn", 3)

	params := map[string]any{
		"_function_name": "dup-fn",
		"StatementId":    "same",
		"Principal":      "sns.amazonaws.com",
		"Action":         "lambda:InvokeFunction",
	}
	_, err := p.AddPermission(context.Background(), newRequest(params))
	require.NoError(t, err)

	_, err = p.AddPermission(context.Background(), newRequest(params))
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	assert.Equal(t, "ResourceConflictException", perr.Code)
	assert.Equal(t, 409, perr.HTTPStatus)
}

func TestAddPermissionPrincipalType(t *testing.T) {
	p := lambda.NewWithLimits(store.NewMemoryResourceStore(), &lambdaexec.MockExecutor{}, lambdaexec.LambdaConfig{})
	createFn(t, p, "principal-fn", 3)

	cases := []struct {
		name      string
		principal string
		wantKey   string
	}{
		{"service", "sns.amazonaws.com", "Service"},
		{"account", "123456789012", "AWS"},
		{"iam arn", "arn:aws:iam::123456789012:root", "AWS"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := p.AddPermission(context.Background(), newRequest(map[string]any{
				"_function_name": "principal-fn",
				"StatementId":    tc.name,
				"Principal":      tc.principal,
				"Action":         "lambda:InvokeFunction",
			}))
			require.NoError(t, err)

			got, err := p.GetPolicy(context.Background(), newRequest(map[string]any{
				"_function_name": "principal-fn",
			}))
			require.NoError(t, err)
			var doc struct {
				Statement []struct {
					Principal any `json:"Principal"`
				} `json:"Statement"`
			}
			require.NoError(t, json.Unmarshal([]byte(got.Data["Policy"].(string)), &doc))
			var found bool
			for _, st := range doc.Statement {
				m, ok := st.Principal.(map[string]any)
				if ok && m[tc.wantKey] == tc.principal {
					found = true
				}
			}
			assert.True(t, found, "principal %q should be emitted under %q", tc.principal, tc.wantKey)
		})
	}
}
