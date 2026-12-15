package secret_test

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz"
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

type secretFieldAuthorizer map[string]bool

func (a secretFieldAuthorizer) AllowsField(_ context.Context, action, resource string) bool {
	return a[action+"|"+resource]
}

func TestSecretProvider_BatchGetReturnedOnlyFieldsGate(t *testing.T) {
	p := newSecretProvider(t)
	routes := p.Routes()
	alpha := callSecret(t, routes, "CreateSecret", map[string]any{"Name": "batch/alpha", "SecretString": "alpha-value"})["ARN"].(string)
	bravo := callSecret(t, routes, "CreateSecret", map[string]any{"Name": "batch/bravo", "SecretString": "bravo-value"})["ARN"].(string)
	charlie := callSecret(t, routes, "CreateSecret", map[string]any{"Name": "batch/charlie", "SecretBinary": "Y2hhcmxpZS1iaW4="})["ARN"].(string)

	nrWithAuthorizer := func(authorizer authz.FieldAuthorizer) *model.NormalizedRequest {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://localhost/", nil)
		if authorizer != nil {
			req = req.WithContext(authz.ContextWithFieldAuthorizer(req.Context(), authorizer))
		}
		nr := snr(map[string]any{"SecretIdList": []any{alpha, bravo, charlie}})
		nr.Raw = req
		return nr
	}

	// Default-off parity: every secret value is returned unchanged.
	plainResp, err := routes["Secret.BatchGetSecretValue"](context.Background(), nrWithAuthorizer(nil))
	require.NoError(t, err)
	plainValues := plainResp.Data["SecretValues"].([]map[string]any)
	require.Len(t, plainValues, 3)
	assert.Equal(t, "alpha-value", plainValues[0]["SecretString"])
	assert.Equal(t, "bravo-value", plainValues[1]["SecretString"])
	assert.NotNil(t, plainValues[2]["SecretBinary"])

	// Per-item returnedOnlyIf authorization: only alpha may include its value.
	// Denied items keep their metadata and the Errors list is untouched.
	authorizer := secretFieldAuthorizer{
		"secretsmanager:GetSecretValue|" + alpha: true,
	}
	resp, err := routes["Secret.BatchGetSecretValue"](context.Background(), nrWithAuthorizer(authorizer))
	require.NoError(t, err)
	values := resp.Data["SecretValues"].([]map[string]any)
	require.Len(t, values, 3)
	assert.Equal(t, alpha, values[0]["ARN"])
	assert.Equal(t, "alpha-value", values[0]["SecretString"])
	assert.Equal(t, bravo, values[1]["ARN"])
	assert.Equal(t, "batch/bravo", values[1]["Name"])
	_, hasBravo := values[1]["SecretString"]
	assert.False(t, hasBravo, "denied SecretString must not be returned")
	assert.Equal(t, charlie, values[2]["ARN"])
	_, hasCharlie := values[2]["SecretBinary"]
	assert.False(t, hasCharlie, "denied SecretBinary must not be returned")
	assert.Empty(t, resp.Data["Errors"].([]map[string]any))

	// Existing per-secret AuthorizeResource errors are preserved alongside
	// the response-field gate.
	nr := nrWithAuthorizer(secretFieldAuthorizer{})
	nr.AuthorizeResource = func(_ context.Context, action, resource string) (bool, string) {
		if action == "secretsmanager:GetSecretValue" && resource == bravo {
			return false, "explicit deny preserved for " + bravo
		}
		return true, ""
	}
	gatedResp, err := routes["Secret.BatchGetSecretValue"](context.Background(), nr)
	require.NoError(t, err)
	gatedValues := gatedResp.Data["SecretValues"].([]map[string]any)
	require.Len(t, gatedValues, 2)
	for _, item := range gatedValues {
		_, hasString := item["SecretString"]
		_, hasBinary := item["SecretBinary"]
		assert.False(t, hasString || hasBinary, "denied secret value leaked: %#v", item)
		assert.NotEmpty(t, item["ARN"])
	}
	gatedErrs := gatedResp.Data["Errors"].([]map[string]any)
	require.Len(t, gatedErrs, 1)
	assert.Equal(t, bravo, gatedErrs[0]["SecretId"])
	assert.Equal(t, "AccessDeniedException", gatedErrs[0]["ErrorCode"])
	assert.Contains(t, gatedErrs[0]["Message"], "explicit deny preserved for "+bravo)
}
