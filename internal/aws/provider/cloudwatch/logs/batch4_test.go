package logs

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/model"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeKMS struct {
	arn string
	err error
}

func (f fakeKMS) ResolveKeyARN(context.Context, string, string, string) (string, error) {
	return f.arn, f.err
}

func logsNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "logs",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
		ResourceID: func(_, name string) string {
			return "arn:aws:logs:us-east-1:000000000000:log-group:" + name
		},
	}
}

func callLogs(t *testing.T, p *Provider, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := p.Routes()["CloudWatchLogs."+action](context.Background(), logsNR(params))
	require.NoError(t, err)
	return resp.Data
}

func TestLogGroupKMSAssociateAndCreate(t *testing.T) {
	p := New()
	p.SetKMSResolver(fakeKMS{arn: "arn:aws:kms:us-east-1:000000000000:key/resolved"})

	callLogs(t, p, "CreateLogGroup", map[string]any{"logGroupName": "/app/encrypted", "kmsKeyId": "alias/app"})
	described := callLogs(t, p, "DescribeLogGroups", map[string]any{})
	groups := described["logGroups"].([]any)
	require.Len(t, groups, 1)
	assert.Equal(t, "arn:aws:kms:us-east-1:000000000000:key/resolved", groups[0].(map[string]any)["kmsKeyId"])

	callLogs(t, p, "CreateLogGroup", map[string]any{"logGroupName": "/app/plain"})
	callLogs(t, p, "AssociateKmsKey", map[string]any{"logGroupName": "/app/plain", "kmsKeyId": "arn:aws:kms:us-east-1:000000000000:key/resolved"})
	described = callLogs(t, p, "DescribeLogGroups", map[string]any{"logGroupNamePrefix": "/app/plain"})
	groups = described["logGroups"].([]any)
	require.Len(t, groups, 1)
	assert.Equal(t, "arn:aws:kms:us-east-1:000000000000:key/resolved", groups[0].(map[string]any)["kmsKeyId"])

	callLogs(t, p, "DisassociateKmsKey", map[string]any{"logGroupName": "/app/plain"})
	described = callLogs(t, p, "DescribeLogGroups", map[string]any{"logGroupNamePrefix": "/app/plain"})
	_, hasKey := described["logGroups"].([]any)[0].(map[string]any)["kmsKeyId"]
	assert.False(t, hasKey)

	// A missing key surfaces as ResourceNotFoundException.
	p.SetKMSResolver(fakeKMS{err: errors.New("not found")})
	_, err := p.Routes()["CloudWatchLogs.CreateLogGroup"](context.Background(), logsNR(map[string]any{
		"logGroupName": "/app/bad",
		"kmsKeyId":     "alias/missing",
	}))
	require.Error(t, err)
	perr := err.(*model.ProviderError)
	assert.Equal(t, "ResourceNotFoundException", perr.Code)
}

func TestLogsResourcePolicies(t *testing.T) {
	p := New()
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"logs.amazonaws.com"},"Action":"logs:PutLogEvents","Resource":"arn:aws:logs:us-east-1:000000000000:log-group:/app/*"}]}`

	put := callLogs(t, p, "PutResourcePolicy", map[string]any{
		"policyName":     "logs-delivery",
		"policyDocument": doc,
		"policyScope":    "ACCOUNT",
	})
	resourcePolicy, ok := put["resourcePolicy"].(map[string]any)
	require.True(t, ok, "PutResourcePolicy response missing resourcePolicy: %#v", put)
	assert.Equal(t, "logs-delivery", resourcePolicy["policyName"])
	assert.Equal(t, doc, resourcePolicy["policyDocument"])
	assert.Greater(t, resourcePolicy["lastUpdatedTime"].(int64), int64(0))
	policies := callLogs(t, p, "DescribeResourcePolicies", map[string]any{})
	list := policies["resourcePolicies"].([]any)
	require.Len(t, list, 1)
	policy := list[0].(map[string]any)
	assert.Equal(t, "logs-delivery", policy["policyName"])
	assert.Equal(t, doc, policy["policyDocument"])
	assert.Equal(t, "ACCOUNT", policy["policyScope"])
	assert.Greater(t, policy["lastUpdatedTime"].(int64), int64(0))

	// Replace in place.
	callLogs(t, p, "PutResourcePolicy", map[string]any{
		"policyName":     "logs-delivery",
		"policyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"logs.amazonaws.com"},"Action":"logs:PutLogEvents","Resource":"arn:aws:logs:us-east-1:000000000000:log-group:/app/*"}]}`,
	})
	policies = callLogs(t, p, "DescribeResourcePolicies", map[string]any{"policyName": "logs-delivery"})
	list = policies["resourcePolicies"].([]any)
	require.Len(t, list, 1)
	assert.Contains(t, list[0].(map[string]any)["policyDocument"], `"Effect":"Allow"`)

	// Invalid JSON and bad scope are rejected.
	_, err := p.Routes()["CloudWatchLogs.PutResourcePolicy"](context.Background(), logsNR(map[string]any{
		"policyName":     "bad",
		"policyDocument": "{not json",
	}))
	require.Error(t, err)
	assert.Equal(t, "InvalidParameterException", err.(*model.ProviderError).Code)

	_, err = p.Routes()["CloudWatchLogs.PutResourcePolicy"](context.Background(), logsNR(map[string]any{
		"policyName":     "bad",
		"policyDocument": doc,
		"policyScope":    "WRONG",
	}))
	require.Error(t, err)

	callLogs(t, p, "DeleteResourcePolicy", map[string]any{"policyName": "logs-delivery"})
	policies = callLogs(t, p, "DescribeResourcePolicies", map[string]any{})
	assert.Empty(t, policies["resourcePolicies"].([]any))

	_, err = p.Routes()["CloudWatchLogs.DeleteResourcePolicy"](context.Background(), logsNR(map[string]any{"policyName": "logs-delivery"}))
	require.Error(t, err)
	assert.Equal(t, "ResourceNotFoundException", err.(*model.ProviderError).Code)
}

func TestSnapshotKeepsKMSAndResourcePolicies(t *testing.T) {
	p := New()
	callLogs(t, p, "CreateLogGroup", map[string]any{"logGroupName": "/app/snap", "kmsKeyId": "alias/app"})
	callLogs(t, p, "PutResourcePolicy", map[string]any{
		"policyName":     "snap-policy",
		"policyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"logs.amazonaws.com"},"Action":"logs:PutLogEvents","Resource":"arn:aws:logs:us-east-1:000000000000:log-group:/app/*"}]}`,
	})

	var buf bytes.Buffer
	require.NoError(t, p.Snapshot(context.Background(), &buf))

	restored := New()
	require.NoError(t, restored.Restore(context.Background(), &buf))
	described := callLogs(t, restored, "DescribeLogGroups", map[string]any{})
	groups := described["logGroups"].([]any)
	require.Len(t, groups, 1)
	assert.Equal(t, "alias/app", groups[0].(map[string]any)["kmsKeyId"])

	policies := callLogs(t, restored, "DescribeResourcePolicies", map[string]any{})
	require.Len(t, policies["resourcePolicies"].([]any), 1)
}
