package lambda_test

import (
	"context"
	"encoding/json"
	"testing"

	"jaiscloud/internal/aws/provider/lambda"
	lambdaexec "jaiscloud/internal/executor/awslambda"
	"jaiscloud/internal/executor/lambdaruntime"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testImageURI = "public.ecr.aws/lambda/python:3.12"

func createImageFn(t *testing.T, p *lambda.FunctionProvider, name string) {
	t.Helper()
	_, err := p.CreateFunction(context.Background(), newRequest(map[string]any{
		"FunctionName": name,
		"PackageType":  "Image",
		"Role":         "arn:aws:iam::000000000000:role/test",
		"Code":         map[string]any{"ImageUri": testImageURI},
	}))
	require.NoError(t, err)
}

func TestImageFunctionImageUriRoundTrips(t *testing.T) {
	ctx := context.Background()
	p := lambda.New(store.NewMemoryResourceStore())
	createImageFn(t, p, "img")

	got, err := p.GetFunction(ctx, newRequest(map[string]any{"_function_name": "img"}))
	require.NoError(t, err)
	code, _ := got.Data["Code"].(map[string]any)
	require.NotNil(t, code)
	assert.Equal(t, testImageURI, code["ImageUri"])
	assert.Equal(t, testImageURI, code["ResolvedImageUri"])
	assert.Equal(t, "ECR", code["RepositoryType"])
	config, _ := got.Data["Configuration"].(map[string]any)
	require.NotNil(t, config)
	assert.NotContains(t, config, "ImageUri", "ImageUri belongs in Code, not the configuration")
}

func TestZipFunctionCodeHasNoImageUri(t *testing.T) {
	ctx := context.Background()
	p := lambda.New(store.NewMemoryResourceStore())
	createFn(t, p, "zip", 3)

	got, err := p.GetFunction(ctx, newRequest(map[string]any{"_function_name": "zip"}))
	require.NoError(t, err)
	code, _ := got.Data["Code"].(map[string]any)
	assert.NotContains(t, code, "ImageUri")
}

func TestImageFunctionInvokeRunsItsImageWithoutHandler(t *testing.T) {
	ctx := context.Background()
	exec := newRecordingExecutor()
	p := lambda.NewWithExecutor(store.NewMemoryResourceStore(), exec)
	createImageFn(t, p, "img")

	_, err := p.InvokeFunction(ctx, newRequest(map[string]any{"_function_name": "img", "Payload": []byte(`{"a":1}`)}))
	require.NoError(t, err)

	exec.mu.Lock()
	defer exec.mu.Unlock()
	require.Len(t, exec.calls, 1)
	assert.Equal(t, testImageURI, exec.calls[0].Image)
	assert.Empty(t, exec.calls[0].Handler, "an image function runs its own entrypoint")
}

func TestImageFunctionInvokeResolvedRunsItsImageWithoutHandler(t *testing.T) {
	ctx := context.Background()
	exec := newRecordingExecutor()
	p := lambda.NewWithExecutor(store.NewMemoryResourceStore(), exec)
	createImageFn(t, p, "img")

	_, err := p.InvokeInternal(ctx, "img", []byte(`{"a":1}`))
	require.NoError(t, err)

	exec.mu.Lock()
	defer exec.mu.Unlock()
	require.Len(t, exec.calls, 1)
	assert.Equal(t, testImageURI, exec.calls[0].Image)
	assert.Empty(t, exec.calls[0].Handler, "an image function runs its own entrypoint")
}

func TestZipFunctionInvokeLeavesImageEmptyAndHandlerIntact(t *testing.T) {
	ctx := context.Background()
	exec := newRecordingExecutor()
	p := lambda.NewWithExecutor(store.NewMemoryResourceStore(), exec)
	createFn(t, p, "zip", 3)

	_, err := p.InvokeFunction(ctx, newRequest(map[string]any{"_function_name": "zip", "Payload": []byte(`{}`)}))
	require.NoError(t, err)

	exec.mu.Lock()
	defer exec.mu.Unlock()
	require.Len(t, exec.calls, 1)
	assert.Empty(t, exec.calls[0].Image)
	assert.Equal(t, "main", exec.calls[0].Handler)
}

func TestUpdateFunctionCodeImageUri(t *testing.T) {
	ctx := context.Background()
	p := lambda.New(store.NewMemoryResourceStore())
	createImageFn(t, p, "img")

	const newImage = "example.com/other:2"
	_, err := p.UpdateFunctionCode(ctx, newRequest(map[string]any{"_function_name": "img", "ImageUri": newImage}))
	require.NoError(t, err)

	got, err := p.GetFunction(ctx, newRequest(map[string]any{"_function_name": "img"}))
	require.NoError(t, err)
	code, _ := got.Data["Code"].(map[string]any)
	assert.Equal(t, newImage, code["ImageUri"])
}

type handlerErrorExecutor struct{ lambdaexec.MockExecutor }

func (*handlerErrorExecutor) Invoke(context.Context, lambdaexec.InvokeRequest) (lambdaexec.InvokeResult, error) {
	return lambdaexec.InvokeResult{
		Payload:       []byte(`{"errorMessage":"boom","errorType":"RuntimeError"}`),
		FunctionError: "Unhandled",
	}, nil
}

func TestImageFunctionHandlerErrorSurfacesFunctionError(t *testing.T) {
	ctx := context.Background()
	p := lambda.NewWithExecutor(store.NewMemoryResourceStore(), &handlerErrorExecutor{})
	createImageFn(t, p, "img")
	resp, err := p.InvokeFunction(ctx, newRequest(map[string]any{"_function_name": "img", "Payload": []byte(`{}`)}))
	require.NoError(t, err)
	assert.Equal(t, "Unhandled", resp.Data["_function_error"])
	assert.JSONEq(t, `{"errorMessage":"boom","errorType":"RuntimeError"}`, string(resp.Data["_payload"].([]byte)))
}

func TestImageFunctionOmitsRuntimeAndHandler(t *testing.T) {
	ctx := context.Background()
	p := lambda.New(store.NewMemoryResourceStore())
	createImageFn(t, p, "img")

	got, err := p.GetFunctionConfiguration(ctx, newRequest(map[string]any{"_function_name": "img"}))
	require.NoError(t, err)
	assert.NotContains(t, got.Data, "Runtime")
	assert.NotContains(t, got.Data, "Handler")

	fn, err := p.GetFunction(ctx, newRequest(map[string]any{"_function_name": "img"}))
	require.NoError(t, err)
	config, _ := fn.Data["Configuration"].(map[string]any)
	assert.NotContains(t, config, "Runtime")
	assert.NotContains(t, config, "Handler")
}

func TestImageFunctionRejectsRuntimeAndHandler(t *testing.T) {
	ctx := context.Background()
	p := lambda.New(store.NewMemoryResourceStore())
	for name, extra := range map[string]map[string]any{
		"runtime": {"Runtime": "python3.12"},
		"handler": {"Handler": "app.handler"},
	} {
		t.Run(name, func(t *testing.T) {
			params := map[string]any{
				"FunctionName": "img-" + name,
				"PackageType":  "Image",
				"Role":         "arn:aws:iam::000000000000:role/test",
				"Code":         map[string]any{"ImageUri": testImageURI},
			}
			for k, v := range extra {
				params[k] = v
			}
			_, err := p.CreateFunction(ctx, newRequest(params))
			require.Error(t, err)
			var pe *model.ProviderError
			require.ErrorAs(t, err, &pe)
			assert.Equal(t, "InvalidParameterValueException", pe.Code)
		})
	}
}

type runtimeStartupErrorExecutor struct{ lambdaexec.MockExecutor }

func (*runtimeStartupErrorExecutor) Invoke(context.Context, lambdaexec.InvokeRequest) (lambdaexec.InvokeResult, error) {
	return lambdaexec.InvokeResult{}, &lambdaruntime.RuntimeError{
		ErrorType: "Runtime.ExitError",
		Message:   "function exited with code 1 before polling /next",
		Logs:      []byte("bad entrypoint"),
	}
}

func TestImageFunctionStartupErrorReturnsRuntimeErrorPayload(t *testing.T) {
	ctx := context.Background()
	p := lambda.NewWithExecutor(store.NewMemoryResourceStore(), &runtimeStartupErrorExecutor{})
	createImageFn(t, p, "img")
	resp, err := p.InvokeFunction(ctx, newRequest(map[string]any{"_function_name": "img", "Payload": []byte(`{}`)}))
	require.NoError(t, err)
	assert.Equal(t, "Unhandled", resp.Data["_function_error"])
	var body map[string]any
	require.NoError(t, json.Unmarshal(resp.Data["_payload"].([]byte), &body))
	assert.Equal(t, "Runtime.ExitError", body["errorType"])
	assert.Contains(t, body["errorMessage"], "exited with code 1")
	assert.Contains(t, body["errorMessage"], "bad entrypoint")
}

func TestImageFunctionPayloadLimitsStillApply(t *testing.T) {
	ctx := context.Background()
	p := lambda.NewWithLimits(store.NewMemoryResourceStore(), &lambdaexec.MockExecutor{}, lambdaexec.LambdaConfig{
		SyncPayloadMax:     4,
		ResponsePayloadMax: 4,
	})
	createImageFn(t, p, "img")
	_, err := p.InvokeFunction(ctx, newRequest(map[string]any{"_function_name": "img", "_payload": []byte(`{"too":"large"}`)}))
	require.Error(t, err)
	var pe *model.ProviderError
	require.ErrorAs(t, err, &pe)
	assert.Equal(t, "RequestEntityTooLargeException", pe.Code)
}

type bigResponseExecutor struct{ lambdaexec.MockExecutor }

func (*bigResponseExecutor) Invoke(context.Context, lambdaexec.InvokeRequest) (lambdaexec.InvokeResult, error) {
	return lambdaexec.InvokeResult{Payload: []byte("12345")}, nil
}

func TestImageFunctionResponseLimitStillApplies(t *testing.T) {
	ctx := context.Background()
	p := lambda.NewWithLimits(store.NewMemoryResourceStore(), &bigResponseExecutor{}, lambdaexec.LambdaConfig{ResponsePayloadMax: 4})
	createImageFn(t, p, "img")
	resp, err := p.InvokeFunction(ctx, newRequest(map[string]any{"_function_name": "img", "Payload": []byte(`{}`)}))
	require.NoError(t, err)
	assert.Equal(t, "Unhandled", resp.Data["_function_error"])
	var body map[string]any
	require.NoError(t, json.Unmarshal(resp.Data["_payload"].([]byte), &body))
	assert.Equal(t, "Function.ResponseSizeTooLarge", body["errorType"])
}
