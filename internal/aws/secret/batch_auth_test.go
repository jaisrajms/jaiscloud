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

func TestSecretProvider_ResourcePolicyAndTagsLookup(t *testing.T) {
	p := newSecretProvider(t)
	routes := p.Routes()
	data := callSecret(t, routes, "CreateSecret", map[string]any{
		"Name":         "lookup/secret",
		"SecretString": "v",
		"Tags":         []any{map[string]any{"Key": "team", "Value": "data"}},
	})
	arn := data["ARN"].(string)
	policyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ssm.amazonaws.com"},"Action":"secretsmanager:GetSecretValue","Resource":"` + arn + `"}]}`
	callSecret(t, routes, "PutResourcePolicy", map[string]any{"SecretId": arn, "ResourcePolicy": policyDoc})

	got, err := p.ResourcePolicyDocument(context.Background(), arn)
	require.NoError(t, err)
	assert.Equal(t, policyDoc, got)
	tags, err := p.ResourceTagsForARN(context.Background(), arn)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"team": "data"}, tags)
	// Lookup by another account's ARN reports no policy.
	got, err = p.ResourcePolicyDocument(context.Background(), strings.Replace(arn, ":000000000000:", ":999999999999:", 1))
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestSecretProvider_BatchGetPerEntryAuthorization(t *testing.T) {
	p := newSecretProvider(t)
	routes := p.Routes()
	alpha := callSecret(t, routes, "CreateSecret", map[string]any{"Name": "batch/alpha", "SecretString": "a"})["ARN"].(string)
	bravo := callSecret(t, routes, "CreateSecret", map[string]any{"Name": "batch/bravo", "SecretString": "b"})["ARN"].(string)

	nr := snr(map[string]any{"SecretIdList": []any{alpha, bravo}})
	nr.AuthorizeResource = func(_ context.Context, action, resource string) (bool, string) {
		if action == "secretsmanager:GetSecretValue" && resource == bravo {
			return false, "User: arn:aws:iam::000000000000:user/reader is not authorized to perform: secretsmanager:GetSecretValue on resource: " + bravo
		}
		return true, ""
	}
	resp, err := routes["Secret.BatchGetSecretValue"](context.Background(), nr)
	require.NoError(t, err)
	values := resp.Data["SecretValues"].([]map[string]any)
	errs := resp.Data["Errors"].([]map[string]any)
	require.Len(t, values, 1)
	assert.Equal(t, alpha, values[0]["ARN"])
	require.Len(t, errs, 1)
	assert.Equal(t, bravo, errs[0]["SecretId"])
	assert.Equal(t, "AccessDeniedException", errs[0]["ErrorCode"])
	assert.Contains(t, errs[0]["Message"], "secretsmanager:GetSecretValue")
}

func TestSecretProvider_BatchGetFiltersPerEntryAuthorization(t *testing.T) {
	p := newSecretProvider(t)
	routes := p.Routes()
	prefix := "filtered-test"
	readable := callSecret(t, routes, "CreateSecret", map[string]any{"Name": prefix + "-readable", "SecretString": "r"})["ARN"].(string)
	unreadable := callSecret(t, routes, "CreateSecret", map[string]any{"Name": prefix + "-unreadable", "SecretString": "u"})["ARN"].(string)

	nr := snr(map[string]any{"Filters": []any{map[string]any{
		"Key":    "name",
		"Values": []any{prefix},
	}}})
	nr.AuthorizeResource = func(_ context.Context, action, resource string) (bool, string) {
		if action == "secretsmanager:GetSecretValue" && resource == unreadable {
			return false, "User: arn:aws:iam::000000000000:user/reader is not authorized to perform: secretsmanager:GetSecretValue on resource: " + unreadable
		}
		return true, ""
	}
	resp, err := routes["Secret.BatchGetSecretValue"](context.Background(), nr)
	require.NoError(t, err)
	values := resp.Data["SecretValues"].([]map[string]any)
	errs := resp.Data["Errors"].([]map[string]any)
	require.Len(t, values, 1)
	assert.Equal(t, readable, values[0]["ARN"])
	require.Len(t, errs, 1)
	assert.Equal(t, unreadable, errs[0]["SecretId"])
	assert.Equal(t, "AccessDeniedException", errs[0]["ErrorCode"])
}

func TestSecretProvider_BatchGetStillReportsMissingSecret(t *testing.T) {
	p := newSecretProvider(t)
	routes := p.Routes()
	alpha := callSecret(t, routes, "CreateSecret", map[string]any{"Name": "batch/ok", "SecretString": "a"})["ARN"].(string)
	resp, err := routes["Secret.BatchGetSecretValue"](context.Background(), snr(map[string]any{
		"SecretIdList": []any{alpha, "batch/missing"},
	}))
	require.NoError(t, err)
	var pe *model.ProviderError
	_ = pe
	assert.Len(t, resp.Data["SecretValues"].([]map[string]any), 1)
	errs := resp.Data["Errors"].([]map[string]any)
	require.Len(t, errs, 1)
	assert.Equal(t, "batch/missing", errs[0]["SecretId"])
	_ = provider.OK
}
