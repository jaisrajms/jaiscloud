package parameter_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"jaiscloud/internal/aws/parameter"
	"jaiscloud/internal/aws/servicecall"
	"jaiscloud/internal/model"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParameterProvider_ResourcePolicyAndTagsLookup(t *testing.T) {
	p := newParamProvider(t)
	routes := p.Routes()
	callParam(t, routes, "PutParameter", map[string]any{
		"Name": "/app/db", "Type": "String", "Value": "v",
		"Tags": []any{map[string]any{"Key": "team", "Value": "data"}},
	})
	arn := "arn:aws:ssm:us-east-1:000000000000:parameter/app/db"
	policyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"ssm:GetParameter","Resource":"` + arn + `"}]}`

	put := callParam(t, routes, "PutResourcePolicy", map[string]any{"ResourceArn": arn, "Policy": policyDoc})
	assert.NotEmpty(t, put["PolicyId"])
	assert.NotEmpty(t, put["PolicyHash"])
	policies := callParam(t, routes, "GetResourcePolicies", map[string]any{"ResourceArn": arn})["Policies"].([]map[string]any)
	require.Len(t, policies, 1)
	assert.Equal(t, policyDoc, policies[0]["Policy"])

	got, err := p.ResourcePolicyDocument(context.Background(), arn)
	require.NoError(t, err)
	assert.Equal(t, policyDoc, got)
	tags, err := p.ResourceTagsForARN(context.Background(), arn)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"team": "data"}, tags)

	callParam(t, routes, "DeleteResourcePolicy", map[string]any{"ResourceArn": arn})
	policies = callParam(t, routes, "GetResourcePolicies", map[string]any{"ResourceArn": arn})["Policies"].([]map[string]any)
	assert.Empty(t, policies)
	got, err = p.ResourcePolicyDocument(context.Background(), arn)
	require.NoError(t, err)
	assert.Empty(t, got)
}

type denySecretGetter struct {
	allow bool
}

func (g denySecretGetter) InternalGetSecretValue(_ context.Context, _, _, _ string) (string, error) {
	if !g.allow {
		return "", errors.New("denied")
	}
	return "supersecret", nil
}

func TestParameterProvider_SecretReferenceAuthorization(t *testing.T) {
	p := parameter.New(parameter.NewMemoryParameterStore(), nil)
	p.SetSecretGetter(denySecretGetter{allow: true})
	routes := p.Routes()

	nr := pnr(map[string]any{
		"Name":           "/aws/reference/secretsmanager/my-secret",
		"WithDecryption": true,
	})
	nr.AuthorizeResource = func(_ context.Context, action, resource string) (bool, string) {
		if action == "secretsmanager:GetSecretValue" {
			return false, "not authorized to perform: secretsmanager:GetSecretValue"
		}
		return true, ""
	}
	_, err := routes["Parameter.GetParameter"](context.Background(), nr)
	require.Error(t, err)
	var pe *model.ProviderError
	require.ErrorAs(t, err, &pe)
	assert.Equal(t, "ValidationException", pe.Code)
	assert.Equal(t, 400, pe.HTTPStatus)
	assert.Equal(t, "An error occurred while calling one AWS dependency service.", pe.Message)

	nr.AuthorizeResource = func(_ context.Context, action, resource string) (bool, string) {
		if action == "secretsmanager:GetSecretValue" && resource == "arn:aws:secretsmanager:us-east-1:000000000000:secret:my-secret-ABC123" {
			return true, ""
		}
		return false, "not authorized"
	}
	p.SetSecretARNResolver(fakeSecretARN("arn:aws:secretsmanager:us-east-1:000000000000:secret:my-secret-ABC123"))
	out := callParam(t, routes, "GetParameter", map[string]any{
		"Name":           "/aws/reference/secretsmanager/my-secret",
		"WithDecryption": true,
	})
	assert.Equal(t, "supersecret", out["Parameter"].(map[string]any)["Value"])

	// WithDecryption is required for the bridge regardless of enforcement.
	nr2 := pnr(map[string]any{"Name": "/aws/reference/secretsmanager/my-secret"})
	nr2.AuthorizeResource = nr.AuthorizeResource
	_, err = routes["Parameter.GetParameter"](context.Background(), nr2)
	require.Error(t, err)
	require.ErrorAs(t, err, &pe)
	assert.Equal(t, "ValidationException", pe.Code)
	assert.Contains(t, pe.Message, "WithDecryption")
}

type fakeSecretARN string

func (f fakeSecretARN) ResolveSecretARN(_ context.Context, _, _, _ string) (string, error) {
	return string(f), nil
}

func TestParameterProvider_ResourcePolicyPreservesVersionAndPolicyID(t *testing.T) {
	ctx := context.Background()
	st := parameter.NewMemoryParameterStore()
	p := parameter.New(st, &model.NoopKeyEncryptor{})
	routes := p.Routes()
	callParam(t, routes, "PutParameter", map[string]any{
		"Name": "/app/policy-version", "Type": "String", "Value": "v1",
	})
	arn := "arn:aws:ssm:us-east-1:000000000000:parameter/app/policy-version"
	before, err := st.GetParameter(ctx, "000000000000", "/app/policy-version")
	require.NoError(t, err)
	historyBefore, err := st.GetParameterHistory(ctx, "000000000000", "/app/policy-version")
	require.NoError(t, err)

	policyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"ssm:GetParameter","Resource":"` + arn + `"}]}`
	put := callParam(t, routes, "PutResourcePolicy", map[string]any{
		"ResourceArn": arn, "Policy": policyDoc, "PolicyId": "caller-policy-id",
	})
	assert.Equal(t, "caller-policy-id", put["PolicyId"])

	after, err := st.GetParameter(ctx, "000000000000", "/app/policy-version")
	require.NoError(t, err)
	assert.Equal(t, before.Version, after.Version, "policy update must not bump parameter version")
	assert.Equal(t, before.UpdatedAt, after.UpdatedAt, "policy update must not change UpdatedAt")
	assert.Equal(t, "caller-policy-id", after.ResourcePolicyID)
	assert.Equal(t, policyDoc, after.ResourcePolicy)
	historyAfter, err := st.GetParameterHistory(ctx, "000000000000", "/app/policy-version")
	require.NoError(t, err)
	assert.Len(t, historyAfter, len(historyBefore), "policy update must not append history")

	policies := callParam(t, routes, "GetResourcePolicies", map[string]any{"ResourceArn": arn})["Policies"].([]map[string]any)
	require.Len(t, policies, 1)
	assert.Equal(t, "caller-policy-id", policies[0]["PolicyId"])
	assert.Equal(t, "caller-policy-id", put["PolicyId"])

	// Overwriting the parameter value keeps the policy and its ID.
	callParam(t, routes, "PutParameter", map[string]any{
		"Name": "/app/policy-version", "Type": "String", "Value": "v2", "Overwrite": true,
	})
	kept, err := st.GetParameter(ctx, "000000000000", "/app/policy-version")
	require.NoError(t, err)
	assert.Equal(t, policyDoc, kept.ResourcePolicy)
	assert.Equal(t, "caller-policy-id", kept.ResourcePolicyID)
	assert.Equal(t, before.Version+1, kept.Version)

	callParam(t, routes, "DeleteResourcePolicy", map[string]any{"ResourceArn": arn})
	cleared, err := st.GetParameter(ctx, "000000000000", "/app/policy-version")
	require.NoError(t, err)
	assert.Empty(t, cleared.ResourcePolicy)
	assert.Empty(t, cleared.ResourcePolicyID)
	assert.Equal(t, before.Version+1, cleared.Version)
}

type captureSecretContextGetter struct {
	src        servicecall.Source
	authorized bool
	hasSrc     bool
}

func (g *captureSecretContextGetter) InternalGetSecretValue(ctx context.Context, _, _, _ string) (string, error) {
	g.src, g.hasSrc = servicecall.FromContext(ctx)
	g.authorized = g.src.AuthorizedByCaller
	return "secret-value", nil
}

func TestParameterSecretReferenceCarriesSSMServiceSource(t *testing.T) {
	p := parameter.New(parameter.NewMemoryParameterStore(), nil)
	getter := &captureSecretContextGetter{}
	p.SetSecretGetter(getter)
	nr := &model.NormalizedRequest{
		Service: "ssm", AccountID: "000000000000", Region: "us-east-1",
		Params:            map[string]any{"Name": "/aws/reference/secretsmanager/app/db", "WithDecryption": true},
		ResourceID:        func(_, name string) string { return "arn:aws:ssm:us-east-1:000000000000:parameter/" + name },
		AuthorizeResource: func(context.Context, string, string) (bool, string) { return true, "" },
	}
	if _, err := p.GetParameter(context.Background(), nr); err != nil {
		t.Fatalf("GetParameter: %v", err)
	}
	if !getter.hasSrc || getter.src.ServicePrincipal != "ssm.amazonaws.com" || getter.src.SourceAccount != "000000000000" ||
		!strings.Contains(getter.src.SourceArn, ":parameter/aws/reference/secretsmanager/app/db") || !getter.authorized {
		t.Fatalf("secret reference source = %+v has=%v authorized=%v", getter.src, getter.hasSrc, getter.authorized)
	}
}
