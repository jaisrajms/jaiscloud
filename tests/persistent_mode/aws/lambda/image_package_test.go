//go:build lambda_e2e

package lambda_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// requireLambdaImageEnv returns the configured Lambda-compatible echo image for
// whichever executor mode this run targets (Docker or K8s).
func requireLambdaImageEnv(t *testing.T) string {
	t.Helper()
	if img := dockerImage(); img != "" {
		return img
	}
	if img := os.Getenv("LAMBDA_E2E_K8S_IMAGE"); img != "" {
		return img
	}
	t.Skip("neither LAMBDA_E2E_DOCKER_IMAGE nor LAMBDA_E2E_K8S_IMAGE set — skipping Lambda image e2e test")
	return ""
}

// TestLambdaImage_PackageTypeImageInvokesItsImage creates an Image function
// from the configured adapter-compatible echo image, verifies GetFunction
// returns the image URI in Code, and invokes it with the image's own entrypoint
// (no handler argument passed to the runtime).
func TestLambdaImage_PackageTypeImageInvokesItsImage(t *testing.T) {
	image := requireLambdaImageEnv(t)
	resetState(t)

	ctx := context.Background()
	c := newLambdaClient(t)

	const name = "image-package-test"
	_, err := c.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String(name),
		PackageType:  types.PackageTypeImage,
		Code:         &types.FunctionCode{ImageUri: aws.String(image)},
		Role:         aws.String("arn:aws:iam::000000000000:role/lambda-role"),
	})
	require.NoError(t, err, "CreateFunction")

	got, err := c.GetFunction(ctx, &awslambda.GetFunctionInput{
		FunctionName: aws.String(name),
	})
	require.NoError(t, err, "GetFunction")
	require.NotNil(t, got.Code)
	assert.Equal(t, image, aws.ToString(got.Code.ImageUri))
	assert.Equal(t, image, aws.ToString(got.Code.ResolvedImageUri))
	assert.Equal(t, "ECR", aws.ToString(got.Code.RepositoryType))

	out, err := c.Invoke(ctx, &awslambda.InvokeInput{
		FunctionName: aws.String(name),
		Payload:      []byte(`{"hello":"image"}`),
	})
	require.NoError(t, err, "Invoke")
	assert.EqualValues(t, 200, out.StatusCode)
	assert.Empty(t, aws.ToString(out.FunctionError), "expected no function error, got: %s", string(out.Payload))

	var resp map[string]any
	require.NoError(t, json.Unmarshal(out.Payload, &resp), "parse response payload: %s", string(out.Payload))
	assert.Equal(t, "image", resp["hello"], "image function must echo its invocation payload")
}

// TestLambdaImage_RuntimeClientOnlyImage exercises the hosted Runtime API with
// an image that has no RIE. The image contract is: echo arbitrary JSON;
// {"mode":"error"} raises a handler error; {"mode":"sleep","seconds":N} sleeps.
// Set LAMBDA_E2E_RIC_IMAGE to such an image and configure the server with
// JAISCLOUD_LAMBDA_RUNTIME_SIDECAR_IMAGE.
func TestLambdaImage_RuntimeClientOnlyImage(t *testing.T) {
	image := os.Getenv("LAMBDA_E2E_RIC_IMAGE")
	require.NotEmpty(t, image, "LAMBDA_E2E_RIC_IMAGE is required for the Runtime-client-only Lambda image e2e test")
	resetState(t)
	ctx := context.Background()
	c := newLambdaClient(t)
	const name = "runtime-client-only-image"
	_, err := c.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String(name),
		PackageType:  types.PackageTypeImage,
		Code:         &types.FunctionCode{ImageUri: aws.String(image)},
		Role:         aws.String("arn:aws:iam::000000000000:role/lambda-role"),
		Timeout:      aws.Int32(3),
	})
	require.NoError(t, err)

	out, err := c.Invoke(ctx, &awslambda.InvokeInput{
		FunctionName: aws.String(name),
		Payload:      []byte(`{"hello":"runtime"}`),
	})
	require.NoError(t, err)
	assert.Empty(t, aws.ToString(out.FunctionError))
	assert.JSONEq(t, `{"hello":"runtime"}`, string(out.Payload))

	// The environment is warm and reusable for a second invocation.
	out, err = c.Invoke(ctx, &awslambda.InvokeInput{
		FunctionName: aws.String(name), Payload: []byte(`{"n":2}`),
	})
	require.NoError(t, err)
	assert.JSONEq(t, `{"n":2}`, string(out.Payload))

	out, err = c.Invoke(ctx, &awslambda.InvokeInput{
		FunctionName: aws.String(name), Payload: []byte(`{"mode":"error"}`),
	})
	require.NoError(t, err)
	assert.Equal(t, "Unhandled", aws.ToString(out.FunctionError))
	assert.Contains(t, string(out.Payload), "errorMessage")

	_, err = c.UpdateFunctionConfiguration(ctx, &awslambda.UpdateFunctionConfigurationInput{
		FunctionName: aws.String(name), Timeout: aws.Int32(1),
	})
	require.NoError(t, err)
	out, err = c.Invoke(ctx, &awslambda.InvokeInput{
		FunctionName: aws.String(name), Payload: []byte(`{"mode":"sleep","seconds":2}`),
	})
	require.NoError(t, err)
	assert.Equal(t, "Unhandled", aws.ToString(out.FunctionError))
	assert.Contains(t, string(out.Payload), "Task timed out")
}

// TestLambdaImage_ImmediateExitReportsRuntimeError verifies that an image which
// exits before polling the Runtime API fails promptly, with the exit code and
// final log line, rather than waiting for the startup timeout.
func TestLambdaImage_ImmediateExitReportsRuntimeError(t *testing.T) {
	image := os.Getenv("LAMBDA_E2E_EXIT_IMAGE")
	require.NotEmpty(t, image, "LAMBDA_E2E_EXIT_IMAGE is required for the immediate-exit Lambda image e2e test")
	resetState(t)
	ctx := context.Background()
	c := newLambdaClient(t)
	const name = "immediate-exit-image"
	_, err := c.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String(name),
		PackageType:  types.PackageTypeImage,
		Code:         &types.FunctionCode{ImageUri: aws.String(image)},
		Role:         aws.String("arn:aws:iam::000000000000:role/lambda-role"),
		Timeout:      aws.Int32(30),
	})
	require.NoError(t, err)

	// First invocation warms node-level images (notably the platform TLS init
	// image) so the timing assertion measures fast-exit handling, not image pulls.
	_, err = c.Invoke(ctx, &awslambda.InvokeInput{
		FunctionName: aws.String(name), Payload: []byte(`{}`),
	})
	require.NoError(t, err)

	start := time.Now()
	out, err := c.Invoke(ctx, &awslambda.InvokeInput{
		FunctionName: aws.String(name), Payload: []byte(`{}`),
	})
	require.NoError(t, err)
	assert.Less(t, time.Since(start), 15*time.Second, "failure must not wait for the 30s startup timeout")
	assert.Equal(t, "Unhandled", aws.ToString(out.FunctionError))
	var body map[string]any
	require.NoError(t, json.Unmarshal(out.Payload, &body), "payload: %s", string(out.Payload))
	assert.Equal(t, "Runtime.ExitError", body["errorType"])
	msg, _ := body["errorMessage"].(string)
	assert.Contains(t, msg, "code 7")
	assert.Contains(t, msg, "fatal: entrypoint failed to start")
}
