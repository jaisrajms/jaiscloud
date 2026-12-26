package lambda_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/lambda"
	"jaiscloud/internal/clock"
	lambdaexec "jaiscloud/internal/executor/awslambda"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCodeSha256IsBase64Everywhere(t *testing.T) {
	p := lambda.NewWithLimits(store.NewMemoryResourceStore(), &lambdaexec.MockExecutor{}, lambdaexec.LambdaConfig{})
	zipBytes := []byte("function zip bytes")
	zipB64 := base64.StdEncoding.EncodeToString(zipBytes)
	sum := sha256.Sum256(zipBytes)
	want := base64.StdEncoding.EncodeToString(sum[:])

	nr := newRequest(map[string]any{
		"FunctionName": "sha-fn",
		"Runtime":      "provided",
		"Role":         "r",
		"Handler":      "h",
		"Code":         map[string]any{"ZipFile": zipB64},
	})
	resp, err := p.CreateFunction(context.Background(), nr)
	require.NoError(t, err)
	assert.Equal(t, want, resp.Data["CodeSha256"])

	got, err := p.GetFunctionConfiguration(context.Background(), newRequest(map[string]any{"_function_name": "sha-fn"}))
	require.NoError(t, err)
	assert.Equal(t, want, got.Data["CodeSha256"])

	full, err := p.GetFunction(context.Background(), newRequest(map[string]any{"_function_name": "sha-fn"}))
	require.NoError(t, err)
	assert.Equal(t, want, full.Data["Configuration"].(map[string]any)["CodeSha256"])

	list, err := p.ListFunctions(context.Background(), newRequest(map[string]any{}))
	require.NoError(t, err)
	fns := list.Data["Functions"].([]map[string]any)
	require.Len(t, fns, 1)
	assert.Equal(t, want, fns[0]["CodeSha256"])

	pub, err := p.PublishVersion(context.Background(), newRequest(map[string]any{"_function_name": "sha-fn"}))
	require.NoError(t, err)
	assert.Equal(t, want, pub.Data["CodeSha256"])

	versions, err := p.ListVersionsByFunction(context.Background(), newRequest(map[string]any{"_function_name": "sha-fn"}))
	require.NoError(t, err)
	for _, v := range versions.Data["Versions"].([]map[string]any) {
		assert.Equal(t, want, v["CodeSha256"])
	}
}

func TestVpcConfigRoundTrip(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	ctx := context.Background()
	require.NoError(t, rs.Create(ctx, "000000000000", "us-east-1", store.ResourceEntry{
		Type: "ec2_subnet",
		ID:   "subnet-111",
		Data: json.RawMessage(`{"SubnetId":"subnet-111","VpcId":"vpc-abc"}`),
	}))
	p := lambda.NewWithLimits(rs, &lambdaexec.MockExecutor{}, lambdaexec.LambdaConfig{})

	create := newRequest(map[string]any{
		"FunctionName": "vpc-fn",
		"Runtime":      "provided",
		"Role":         "r",
		"Handler":      "h",
		"Code":         testCodeParam(),
		"VpcConfig": map[string]any{
			"SubnetIds":               []any{"subnet-111"},
			"SecurityGroupIds":        []any{"sg-111"},
			"Ipv6AllowedForDualStack": true,
		},
	})
	resp, err := p.CreateFunction(ctx, create)
	require.NoError(t, err)
	vc := resp.Data["VpcConfig"].(map[string]any)
	assert.Equal(t, "vpc-abc", vc["VpcId"])
	assert.Equal(t, []any{"subnet-111"}, vc["SubnetIds"])
	assert.Equal(t, []any{"sg-111"}, vc["SecurityGroupIds"])
	assert.Equal(t, true, vc["Ipv6AllowedForDualStack"])

	got, err := p.GetFunctionConfiguration(ctx, newRequest(map[string]any{"_function_name": "vpc-fn"}))
	require.NoError(t, err)
	vc = got.Data["VpcConfig"].(map[string]any)
	assert.Equal(t, "vpc-abc", vc["VpcId"])

	// An update carrying an empty SubnetIds list removes the VPC configuration.
	_, err = p.UpdateFunctionConfiguration(ctx, newRequest(map[string]any{
		"_function_name": "vpc-fn",
		"VpcConfig":      map[string]any{"SubnetIds": []any{}},
	}))
	require.NoError(t, err)
	got, err = p.GetFunctionConfiguration(ctx, newRequest(map[string]any{"_function_name": "vpc-fn"}))
	require.NoError(t, err)
	_, hasVpc := got.Data["VpcConfig"]
	assert.False(t, hasVpc)
}

func TestLastUpdateStatusAndConflict(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	p := lambda.NewWithLimits(store.NewMemoryResourceStore(), &lambdaexec.MockExecutor{}, lambdaexec.LambdaConfig{})
	createFn(t, p, "update-fn", 3)

	got, err := p.GetFunctionConfiguration(context.Background(), newRequest(map[string]any{"_function_name": "update-fn"}))
	require.NoError(t, err)
	assert.Equal(t, "Successful", got.Data["LastUpdateStatus"])
	assert.Equal(t, "Active", got.Data["State"])
	assert.Equal(t, "", got.Data["LastUpdateStatusReason"])
	assert.Equal(t, "", got.Data["LastUpdateStatusReasonCode"])

	upd, err := p.UpdateFunctionConfiguration(context.Background(), newRequest(map[string]any{
		"_function_name": "update-fn",
		"Description":    "changed",
	}))
	require.NoError(t, err)
	assert.Equal(t, "InProgress", upd.Data["LastUpdateStatus"])

	// A second update during the InProgress window conflicts.
	_, err = p.UpdateFunctionConfiguration(context.Background(), newRequest(map[string]any{
		"_function_name": "update-fn",
		"Description":    "changed again",
	}))
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	assert.Equal(t, "ResourceConflictException", perr.Code)

	// Once the window elapses the read settles to Successful and the reason
	// fields become empty strings.
	clock.SetGlobalClock(clock.FixedClock{T: base.Add(2 * time.Second)})
	got, err = p.GetFunctionConfiguration(context.Background(), newRequest(map[string]any{"_function_name": "update-fn"}))
	require.NoError(t, err)
	assert.Equal(t, "Successful", got.Data["LastUpdateStatus"])
	assert.Equal(t, "", got.Data["LastUpdateStatusReason"])
	assert.Equal(t, "", got.Data["LastUpdateStatusReasonCode"])

	// And the next update is accepted again.
	_, err = p.UpdateFunctionCode(context.Background(), newRequest(map[string]any{
		"_function_name": "update-fn",
		"ZipFile":        base64.StdEncoding.EncodeToString([]byte("new code")),
	}))
	require.NoError(t, err)
}

func TestAddPermissionQualifierRoundTrip(t *testing.T) {
	p := lambda.NewWithLimits(store.NewMemoryResourceStore(), &lambdaexec.MockExecutor{}, lambdaexec.LambdaConfig{})
	createFn(t, p, "perm-fn", 3)

	_, err := p.AddPermission(context.Background(), newRequest(map[string]any{
		"_function_name": "perm-fn",
		"StatementId":    "perm-1",
		"Action":         "lambda:InvokeFunction",
		"Principal":      "sns.amazonaws.com",
		"SourceArn":      "arn:aws:sns:us-east-1:000000000000:topic",
		"Qualifier":      "stable",
	}))
	require.NoError(t, err)

	got, err := p.GetPolicy(context.Background(), newRequest(map[string]any{
		"_function_name": "perm-fn",
		"Qualifier":      "stable",
	}))
	require.NoError(t, err)
	var doc struct {
		Statement []struct {
			Resource string `json:"Resource"`
		} `json:"Statement"`
	}
	require.NoError(t, json.Unmarshal([]byte(got.Data["Policy"].(string)), &doc))
	require.Len(t, doc.Statement, 1)
	assert.Equal(t, "arn:aws:lambda:us-east-1:000000000000:function:perm-fn:stable", doc.Statement[0].Resource)

	// The unqualified policy does not see alias statements.
	_, err = p.GetPolicy(context.Background(), newRequest(map[string]any{"_function_name": "perm-fn"}))
	require.Error(t, err)

	_, err = p.RemovePermission(context.Background(), newRequest(map[string]any{
		"_function_name": "perm-fn",
		"_statement_id":  "perm-1",
		"Qualifier":      "stable",
	}))
	require.NoError(t, err)
	_, err = p.GetPolicy(context.Background(), newRequest(map[string]any{
		"_function_name": "perm-fn",
		"Qualifier":      "stable",
	}))
	require.Error(t, err)
}
