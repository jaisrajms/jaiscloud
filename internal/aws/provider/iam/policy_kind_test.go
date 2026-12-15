package iam_test

import (
	"testing"

	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
)

func TestProviderPolicyKindValidation(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	withPrincipal := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"*"}]}`
	noResource := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject"}]}`
	validIdentity := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`
	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`

	perr := callIAMErr(t, routes, "CreatePolicy", map[string]any{"PolicyName": "bad-principal", "PolicyDocument": withPrincipal})
	assert.Equal(t, "MalformedPolicyDocument", perr.Code)
	perr = callIAMErr(t, routes, "CreatePolicy", map[string]any{"PolicyName": "no-resource", "PolicyDocument": noResource})
	assert.Equal(t, "MalformedPolicyDocument", perr.Code)

	created := callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "good",
		"PolicyDocument": validIdentity,
	})
	policyARN := created["Policy"].(map[string]any)["Arn"].(string)
	perr = callIAMErr(t, routes, "CreatePolicyVersion", map[string]any{
		"PolicyArn":      policyARN,
		"PolicyDocument": withPrincipal,
	})
	assert.Equal(t, "MalformedPolicyDocument", perr.Code)
	callIAM(t, routes, "CreatePolicyVersion", map[string]any{
		"PolicyArn":      policyARN,
		"PolicyDocument": validIdentity,
	})

	// Trust policies may carry Principal and omit Resource.
	callIAM(t, routes, "CreateRole", map[string]any{"RoleName": "trust-role", "AssumeRolePolicyDocument": trust})
	callIAM(t, routes, "UpdateAssumeRolePolicy", map[string]any{"RoleName": "trust-role", "PolicyDocument": trust})
	perr = callIAMErr(t, routes, "UpdateAssumeRolePolicy", map[string]any{
		"RoleName": "trust-role", "PolicyDocument": `{"Statement":[`,
	})
	assert.Equal(t, "MalformedPolicyDocument", perr.Code)

	// Inline identity policies reject Principal and missing Resource.
	perr = callIAMErr(t, routes, "PutRolePolicy", map[string]any{
		"RoleName": "trust-role", "PolicyName": "bad", "PolicyDocument": withPrincipal,
	})
	assert.Equal(t, "MalformedPolicyDocument", perr.Code)
	callIAM(t, routes, "CreateGroup", map[string]any{"GroupName": "g"})
	perr = callIAMErr(t, routes, "PutGroupPolicy", map[string]any{
		"GroupName": "g", "PolicyName": "bad", "PolicyDocument": noResource,
	})
	assert.Equal(t, "MalformedPolicyDocument", perr.Code)
	callIAM(t, routes, "PutGroupPolicy", map[string]any{
		"GroupName": "g", "PolicyName": "good", "PolicyDocument": validIdentity,
	})
}
