package iam_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func b5NR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "iam",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			switch resourceType {
			case "iam-role":
				return "arn:aws:iam::000000000000:role/" + name
			case "iam-user":
				return "arn:aws:iam::000000000000:user/" + name
			case "iam-instance-profile":
				return "arn:aws:iam::000000000000:instance-profile/" + name
			}
			return "arn:aws:iam::000000000000:policy/" + name
		},
	}
}

func callB5(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["IAM."+action](context.Background(), b5NR(params))
	require.NoError(t, err)
	return resp.Data
}

func TestPolicyDescriptionRoundTrip(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	doc := `{"Version":"2012-10-17","Statement":[]}`

	created := callB5(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "described",
		"PolicyDocument": doc,
		"Description":    "described policy",
	})
	arn := created["Policy"].(map[string]any)["Arn"].(string)
	assert.Equal(t, "described policy", created["Policy"].(map[string]any)["Description"])

	got := callB5(t, routes, "GetPolicy", map[string]any{"PolicyArn": arn})
	assert.Equal(t, "described policy", got["Policy"].(map[string]any)["Description"])

	listed := callB5(t, routes, "ListPolicies", map[string]any{"Scope": "Local"})
	assert.Equal(t, "described policy", listed["Policies"].([]map[string]any)[0]["Description"])
}

func TestRoleDescriptionsAndEntities(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	assume := `{"Version":"2012-10-17","Statement":[]}`

	callB5(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "attached",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[]}`,
	})
	policyArn := "arn:aws:iam::000000000000:policy/attached"

	callB5(t, routes, "CreateRole", map[string]any{
		"RoleName":                 "described-role",
		"AssumeRolePolicyDocument": assume,
		"Description":              "initial",
		"MaxSessionDuration":       float64(3600),
	})
	got := callB5(t, routes, "GetRole", map[string]any{"RoleName": "described-role"})
	assert.Equal(t, "initial", got["Role"].(map[string]any)["Description"])

	updated := callB5(t, routes, "UpdateRoleDescription", map[string]any{
		"RoleName": "described-role", "Description": "changed",
	})
	assert.Equal(t, "changed", updated["Role"].(map[string]any)["Description"])

	callB5(t, routes, "UpdateRole", map[string]any{
		"RoleName": "described-role", "Description": "via update", "MaxSessionDuration": float64(7200),
	})
	got = callB5(t, routes, "GetRole", map[string]any{"RoleName": "described-role"})
	assert.Equal(t, "via update", got["Role"].(map[string]any)["Description"])
	assert.Equal(t, 7200, got["Role"].(map[string]any)["MaxSessionDuration"])

	callB5(t, routes, "CreateUser", map[string]any{"UserName": "described-user"})
	callB5(t, routes, "AttachRolePolicy", map[string]any{"RoleName": "described-role", "PolicyArn": policyArn})
	callB5(t, routes, "AttachUserPolicy", map[string]any{"UserName": "described-user", "PolicyArn": policyArn})

	entities := callB5(t, routes, "ListEntitiesForPolicy", map[string]any{"PolicyArn": policyArn})
	require.Len(t, entities["PolicyRoles"].([]map[string]any), 1)
	require.Len(t, entities["PolicyUsers"].([]map[string]any), 1)
	assert.Equal(t, "described-role", entities["PolicyRoles"].([]map[string]any)[0]["RoleName"])
	assert.Equal(t, "described-user", entities["PolicyUsers"].([]map[string]any)[0]["UserName"])

	filtered := callB5(t, routes, "ListEntitiesForPolicy", map[string]any{"PolicyArn": policyArn, "EntityFilter": "Role"})
	assert.Len(t, filtered["PolicyRoles"].([]map[string]any), 1)
	assert.Empty(t, filtered["PolicyUsers"].([]map[string]any))
}
