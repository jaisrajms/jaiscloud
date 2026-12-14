package iam_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreateIAMEntitiesRejectDuplicateNames(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	doc := `{"Version":"2012-10-17","Statement":[]}`
	assume := `{"Version":"2012-10-17","Statement":[]}`

	created := callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "duplicate-policy",
		"PolicyDocument": doc,
	})
	policyArn := created["Policy"].(map[string]any)["Arn"].(string)
	perr := callIAMErr(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "duplicate-policy",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"*","Resource":"*"}]}`,
	})
	assert.Equal(t, "EntityAlreadyExists", perr.Code)
	assert.Equal(t, 409, perr.HTTPStatus)
	assert.Contains(t, perr.Message, "A policy called duplicate-policy already exists")

	version := callIAM(t, routes, "GetPolicyVersion", map[string]any{
		"PolicyArn": policyArn,
		"VersionId": "v1",
	})
	assert.Equal(t, doc, version["PolicyVersion"].(map[string]any)["Document"])

	cases := []struct {
		action string
		field  string
		params map[string]any
	}{
		{"CreateRole", "RoleName", map[string]any{"RoleName": "duplicate-role", "AssumeRolePolicyDocument": assume}},
		{"CreateUser", "UserName", map[string]any{"UserName": "duplicate-user"}},
		{"CreateGroup", "GroupName", map[string]any{"GroupName": "duplicate-group"}},
		{"CreateInstanceProfile", "InstanceProfileName", map[string]any{"InstanceProfileName": "duplicate-profile"}},
		{"CreateOpenIDConnectProvider", "Url", map[string]any{"Url": "https://duplicate.example.com"}},
	}
	for _, tc := range cases {
		t.Run(tc.action, func(t *testing.T) {
			callIAM(t, routes, tc.action, tc.params)
			perr := callIAMErr(t, routes, tc.action, tc.params)
			assert.Equal(t, "EntityAlreadyExists", perr.Code)
			assert.Equal(t, 409, perr.HTTPStatus)
		})
	}

	// The first entity is still readable after every rejected duplicate.
	got, err := routes["IAM.GetRole"](context.Background(), iamNR(map[string]any{"RoleName": "duplicate-role"}))
	require.NoError(t, err)
	assert.Equal(t, "duplicate-role", got.Data["Role"].(map[string]any)["RoleName"])
}
