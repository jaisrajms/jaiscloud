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

func boundaryNR(params map[string]any) *model.NormalizedRequest {
	nr := iamNR(params)
	nr.AccountID = "000000000000"
	return nr
}

func callBoundary(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["IAM."+action](context.Background(), boundaryNR(params))
	require.NoError(t, err)
	return resp.Data
}

func TestRolePermissionsBoundaryRoundTrip(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	assume := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	doc := `{"Version":"2012-10-17","Statement":[]}`
	for _, name := range []string{"boundary", "next"} {
		callBoundary(t, routes, "CreatePolicy", map[string]any{"PolicyName": name, "PolicyDocument": doc})
	}

	created := callBoundary(t, routes, "CreateRole", map[string]any{
		"RoleName":                 "bounded",
		"AssumeRolePolicyDocument": assume,
		"PermissionsBoundary":      "arn:aws:iam::000000000000:policy/boundary",
	})
	boundary := created["Role"].(map[string]any)["PermissionsBoundary"].(map[string]any)
	assert.Equal(t, "PermissionsBoundaryPolicy", boundary["PermissionsBoundaryType"])
	assert.Equal(t, "arn:aws:iam::000000000000:policy/boundary", boundary["PermissionsBoundaryArn"])

	got := callBoundary(t, routes, "GetRole", map[string]any{"RoleName": "bounded"})
	assert.Equal(t, "arn:aws:iam::000000000000:policy/boundary",
		got["Role"].(map[string]any)["PermissionsBoundary"].(map[string]any)["PermissionsBoundaryArn"])

	listed := callBoundary(t, routes, "ListRoles", map[string]any{})
	roles := listed["Roles"].([]map[string]any)
	require.Len(t, roles, 1)
	assert.NotNil(t, roles[0]["PermissionsBoundary"])

	callBoundary(t, routes, "PutRolePermissionsBoundary", map[string]any{
		"RoleName":            "bounded",
		"PermissionsBoundary": "arn:aws:iam::000000000000:policy/next",
	})
	got = callBoundary(t, routes, "GetRole", map[string]any{"RoleName": "bounded"})
	assert.Equal(t, "arn:aws:iam::000000000000:policy/next",
		got["Role"].(map[string]any)["PermissionsBoundary"].(map[string]any)["PermissionsBoundaryArn"])

	callBoundary(t, routes, "DeleteRolePermissionsBoundary", map[string]any{"RoleName": "bounded"})
	got = callBoundary(t, routes, "GetRole", map[string]any{"RoleName": "bounded"})
	assert.Nil(t, got["Role"].(map[string]any)["PermissionsBoundary"])
}

func TestUserPermissionsBoundaryRoundTrip(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	doc := `{"Version":"2012-10-17","Statement":[]}`
	for _, name := range []string{"user-boundary", "next-user"} {
		callBoundary(t, routes, "CreatePolicy", map[string]any{"PolicyName": name, "PolicyDocument": doc})
	}

	created := callBoundary(t, routes, "CreateUser", map[string]any{
		"UserName":            "bounded-user",
		"PermissionsBoundary": "arn:aws:iam::000000000000:policy/user-boundary",
	})
	boundary := created["User"].(map[string]any)["PermissionsBoundary"].(map[string]any)
	assert.Equal(t, "arn:aws:iam::000000000000:policy/user-boundary", boundary["PermissionsBoundaryArn"])

	listed := callBoundary(t, routes, "ListUsers", map[string]any{})
	assert.NotNil(t, listed["Users"].([]map[string]any)[0]["PermissionsBoundary"])

	callBoundary(t, routes, "PutUserPermissionsBoundary", map[string]any{
		"UserName":            "bounded-user",
		"PermissionsBoundary": "arn:aws:iam::000000000000:policy/next-user",
	})
	got := callBoundary(t, routes, "GetUser", map[string]any{"UserName": "bounded-user"})
	assert.Equal(t, "arn:aws:iam::000000000000:policy/next-user",
		got["User"].(map[string]any)["PermissionsBoundary"].(map[string]any)["PermissionsBoundaryArn"])

	callBoundary(t, routes, "DeleteUserPermissionsBoundary", map[string]any{"UserName": "bounded-user"})
	got = callBoundary(t, routes, "GetUser", map[string]any{"UserName": "bounded-user"})
	assert.Nil(t, got["User"].(map[string]any)["PermissionsBoundary"])
}
