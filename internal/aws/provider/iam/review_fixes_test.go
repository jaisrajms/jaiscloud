package iam_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIAMResolverPathsAndNoFillOperations(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	ctx := context.Background()
	assume := `{"Version":"2012-10-17","Statement":[]}`
	doc := `{"Version":"2012-10-17","Statement":[]}`

	roleArn := callIAM(t, routes, "CreateRole", map[string]any{
		"RoleName": "admin", "AssumeRolePolicyDocument": assume, "Path": "/team/",
	})["Role"].(map[string]any)["Arn"].(string)
	userArn := callIAM(t, routes, "CreateUser", map[string]any{
		"UserName": "admin", "Path": "/team/",
	})["User"].(map[string]any)["Arn"].(string)
	groupArn := callIAM(t, routes, "CreateGroup", map[string]any{
		"GroupName": "admin", "Path": "/team/",
	})["Group"].(map[string]any)["Arn"].(string)
	profileArn := callIAM(t, routes, "CreateInstanceProfile", map[string]any{
		"InstanceProfileName": "admin", "Path": "/team/",
	})["InstanceProfile"].(map[string]any)["Arn"].(string)
	policyArn := callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName": "admin", "PolicyDocument": doc, "Path": "/team/",
	})["Policy"].(map[string]any)["Arn"].(string)

	assert.Equal(t, "arn:aws:iam::000000000000:role/team/admin", roleArn)
	for _, tc := range []struct {
		typ, identifier, want string
	}{
		{"role", "admin", roleArn},
		{"role", "team/admin", roleArn},
		{"role", roleArn, roleArn},
		{"user", "admin", userArn},
		{"user", "team/admin", userArn},
		{"group", "admin", groupArn},
		{"group", "team/admin", groupArn},
		{"instance-profile", "admin", profileArn},
		{"instance-profile", "team/admin", profileArn},
		{"policy", "admin", policyArn},
		{"policy", "team/admin", policyArn},
	} {
		got, err := p.ResolveEntityARN(ctx, "000000000000", tc.typ, tc.identifier)
		require.NoError(t, err)
		assert.Equal(t, tc.want, got, "%s/%s", tc.typ, tc.identifier)
	}
	if got, err := p.ResolveEntityARN(ctx, "000000000000", "role", "missing"); err != nil || got != "" {
		t.Fatalf("missing role = %q, %v", got, err)
	}

	// Service-linked role ARN derivation matches creation, including custom suffix.
	slr, err := p.ResolveServiceLinkedRoleARN(ctx, "000000000000", "aws", "elasticloadbalancing.amazonaws.com", "")
	require.NoError(t, err)
	assert.Equal(t, "arn:aws:iam::000000000000:role/aws-service-role/elasticloadbalancing.amazonaws.com/AWSServiceRoleForElasticLoadBalancing", slr)
	slrSuffix, err := p.ResolveServiceLinkedRoleARN(ctx, "000000000000", "aws-us-gov", "ecs.amazonaws.com", "blue")
	require.NoError(t, err)
	assert.Equal(t, "arn:aws-us-gov:iam::000000000000:role/aws-service-role/ecs.amazonaws.com/AWSServiceRoleForECS_blue", slrSuffix)
}

func TestIAMDeleteConflictsAndSLRDeletionTaskPersistence(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	ctx := context.Background()
	assume := `{"Version":"2012-10-17","Statement":[]}`

	// Instance profile with an attached role conflicts on delete.
	callIAM(t, routes, "CreateRole", map[string]any{"RoleName": "web", "AssumeRolePolicyDocument": assume})
	callIAM(t, routes, "CreateInstanceProfile", map[string]any{"InstanceProfileName": "web"})
	callIAM(t, routes, "AddRoleToInstanceProfile", map[string]any{"InstanceProfileName": "web", "RoleName": "web"})
	perr := callIAMErr(t, routes, "DeleteInstanceProfile", map[string]any{"InstanceProfileName": "web"})
	assert.Equal(t, "DeleteConflict", perr.Code)
	assert.Equal(t, 409, perr.HTTPStatus)
	callIAM(t, routes, "RemoveRoleFromInstanceProfile", map[string]any{"InstanceProfileName": "web", "RoleName": "web"})
	callIAM(t, routes, "DeleteInstanceProfile", map[string]any{"InstanceProfileName": "web"})
	if got, err := p.ResolveEntityARN(ctx, "000000000000", "instance-profile", "web"); err != nil || got != "" {
		t.Fatalf("deleted instance profile still resolves: %q %v", got, err)
	}

	// Policy with a non-default version conflicts on delete.
	policyArn := callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName": "versioned", "PolicyDocument": `{"Version":"2012-10-17","Statement":[]}`,
	})["Policy"].(map[string]any)["Arn"].(string)
	callIAM(t, routes, "CreatePolicyVersion", map[string]any{
		"PolicyArn": policyArn, "PolicyDocument": `{"Version":"2012-10-17","Statement":[]}`, "SetAsDefault": "false",
	})
	perr = callIAMErr(t, routes, "DeletePolicy", map[string]any{"PolicyArn": policyArn})
	assert.Equal(t, "DeleteConflict", perr.Code)
	assert.Equal(t, 409, perr.HTTPStatus)
	callIAM(t, routes, "DeletePolicyVersion", map[string]any{"PolicyArn": policyArn, "VersionId": "v2"})
	callIAM(t, routes, "DeletePolicy", map[string]any{"PolicyArn": policyArn})

	// SLR deletion stores the task -> role ARN mapping even after the role row
	// is gone, so authorization can resolve the status-check target.
	created := callIAM(t, routes, "CreateServiceLinkedRole", map[string]any{
		"AWSServiceName": "elasticloadbalancing.amazonaws.com",
	})["Role"].(map[string]any)
	roleArn := created["Arn"].(string)
	deleted := callIAM(t, routes, "DeleteServiceLinkedRole", map[string]any{
		"RoleName": created["RoleName"],
	})
	taskID := deleted["DeletionTaskId"].(string)
	require.NotEmpty(t, taskID)
	got, err := p.ResolveDeletionTaskARN(ctx, "000000000000", taskID)
	require.NoError(t, err)
	assert.Equal(t, roleArn, got)
	// Unknown task fails to a blank ARN (resolver hook falls back fail-closed).
	got, err = p.ResolveDeletionTaskARN(ctx, "000000000000", "task/unknown")
	require.NoError(t, err)
	assert.Empty(t, got)
}
