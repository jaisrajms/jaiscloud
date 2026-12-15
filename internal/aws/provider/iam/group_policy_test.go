package iam_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGroupAttachedPolicyRoutes(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	callIAM(t, routes, "CreateGroup", map[string]any{"GroupName": "devs"})
	created := callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "s3-read",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})
	policyARN := created["Policy"].(map[string]any)["Arn"].(string)

	callIAM(t, routes, "AttachGroupPolicy", map[string]any{"GroupName": "devs", "PolicyArn": policyARN})
	// Idempotent attach.
	callIAM(t, routes, "AttachGroupPolicy", map[string]any{"GroupName": "devs", "PolicyArn": policyARN})
	// AWS managed policy attachment is also listed.
	callIAM(t, routes, "AttachGroupPolicy", map[string]any{
		"GroupName": "devs",
		"PolicyArn": "arn:aws:iam::aws:policy/ReadOnlyAccess",
	})

	listed := callIAM(t, routes, "ListAttachedGroupPolicies", map[string]any{"GroupName": "devs"})
	attached := listed["AttachedPolicies"].([]map[string]any)
	require.Len(t, attached, 2)
	attachedByARN := map[string]string{}
	for _, p := range attached {
		attachedByARN[p["PolicyArn"].(string)] = p["PolicyName"].(string)
	}
	assert.Equal(t, "s3-read", attachedByARN[policyARN])
	assert.Equal(t, "ReadOnlyAccess", attachedByARN["arn:aws:iam::aws:policy/ReadOnlyAccess"])
	assert.False(t, listed["IsTruncated"].(bool))

	entities := callIAM(t, routes, "ListEntitiesForPolicy", map[string]any{"PolicyArn": policyARN})
	groups := entities["PolicyGroups"].([]map[string]any)
	require.Len(t, groups, 1)
	assert.Equal(t, "devs", groups[0]["GroupName"])
	assert.NotEmpty(t, groups[0]["GroupId"])

	filtered := callIAM(t, routes, "ListEntitiesForPolicy", map[string]any{
		"PolicyArn": policyARN, "EntityFilter": "Group",
	})
	require.Len(t, filtered["PolicyGroups"].([]map[string]any), 1)

	callIAM(t, routes, "DetachGroupPolicy", map[string]any{"GroupName": "devs", "PolicyArn": policyARN})
	listed = callIAM(t, routes, "ListAttachedGroupPolicies", map[string]any{"GroupName": "devs"})
	attached = listed["AttachedPolicies"].([]map[string]any)
	require.Len(t, attached, 1)
	assert.Equal(t, "ReadOnlyAccess", attached[0]["PolicyName"])

	perr := callIAMErr(t, routes, "AttachGroupPolicy", map[string]any{
		"GroupName": "devs", "PolicyArn": "arn:aws:iam::000000000000:policy/missing",
	})
	assert.Equal(t, "NoSuchEntity", perr.Code)
	perr = callIAMErr(t, routes, "AttachGroupPolicy", map[string]any{
		"GroupName": "missing", "PolicyArn": policyARN,
	})
	assert.Equal(t, "NoSuchEntity", perr.Code)
	perr = callIAMErr(t, routes, "DetachGroupPolicy", map[string]any{
		"GroupName": "devs", "PolicyArn": "arn:aws:iam::000000000000:policy/missing",
	})
	assert.Equal(t, "NoSuchEntity", perr.Code)
}

func TestGroupInlinePolicyRoutes(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	callIAM(t, routes, "CreateGroup", map[string]any{"GroupName": "devs"})
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*"}]}`

	callIAM(t, routes, "PutGroupPolicy", map[string]any{
		"GroupName": "devs", "PolicyName": "inline-list", "PolicyDocument": doc,
	})
	got := callIAM(t, routes, "GetGroupPolicy", map[string]any{"GroupName": "devs", "PolicyName": "inline-list"})
	assert.Equal(t, "devs", got["GroupName"])
	assert.Equal(t, "inline-list", got["PolicyName"])
	assert.Equal(t, doc, got["PolicyDocument"])

	callIAM(t, routes, "PutGroupPolicy", map[string]any{
		"GroupName": "devs", "PolicyName": "second", "PolicyDocument": doc,
	})
	listed := callIAM(t, routes, "ListGroupPolicies", map[string]any{"GroupName": "devs"})
	names := listed["PolicyNames"].([]string)
	require.ElementsMatch(t, []string{"inline-list", "second"}, names)

	callIAM(t, routes, "DeleteGroupPolicy", map[string]any{"GroupName": "devs", "PolicyName": "inline-list"})
	listed = callIAM(t, routes, "ListGroupPolicies", map[string]any{"GroupName": "devs"})
	assert.Equal(t, []string{"second"}, listed["PolicyNames"].([]string))

	perr := callIAMErr(t, routes, "PutGroupPolicy", map[string]any{
		"GroupName": "devs", "PolicyName": "bad", "PolicyDocument": `{"Statement":[`,
	})
	assert.Equal(t, "MalformedPolicyDocument", perr.Code)
	perr = callIAMErr(t, routes, "GetGroupPolicy", map[string]any{"GroupName": "devs", "PolicyName": "missing"})
	assert.Equal(t, "NoSuchEntity", perr.Code)
	perr = callIAMErr(t, routes, "PutGroupPolicy", map[string]any{
		"GroupName": "missing", "PolicyName": "x", "PolicyDocument": doc,
	})
	assert.Equal(t, "NoSuchEntity", perr.Code)
	perr = callIAMErr(t, routes, "ListGroupPolicies", map[string]any{"GroupName": "missing"})
	assert.Equal(t, "NoSuchEntity", perr.Code)
}

func TestPolicyAttachmentCountsIncludeUsersAndGroups(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	p := iam.New(rs)
	routes := p.Routes()
	callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "shared",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})
	policyARN := "arn:aws:iam::000000000000:policy/shared"
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "alice"})
	callIAM(t, routes, "CreateGroup", map[string]any{"GroupName": "devs"})
	assume := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	callIAM(t, routes, "CreateRole", map[string]any{"RoleName": "app", "AssumeRolePolicyDocument": assume})

	callIAM(t, routes, "AttachUserPolicy", map[string]any{"UserName": "alice", "PolicyArn": policyARN})
	callIAM(t, routes, "AttachGroupPolicy", map[string]any{"GroupName": "devs", "PolicyArn": policyARN})
	callIAM(t, routes, "AttachRolePolicy", map[string]any{"RoleName": "app", "PolicyArn": policyARN})

	got := callIAM(t, routes, "GetPolicy", map[string]any{"PolicyArn": policyARN})
	assert.Equal(t, 3, got["Policy"].(map[string]any)["AttachmentCount"])

	listed := callIAM(t, routes, "ListPolicies", map[string]any{"Scope": "Local"})
	for _, item := range listed["Policies"].([]map[string]any) {
		if item["Arn"] == policyARN {
			assert.Equal(t, 3, item["AttachmentCount"])
		}
	}

	perr := callIAMErr(t, routes, "DeletePolicy", map[string]any{"PolicyArn": policyARN})
	assert.Equal(t, "DeleteConflict", perr.Code)
	assert.Equal(t, 409, perr.HTTPStatus)

	callIAM(t, routes, "DetachUserPolicy", map[string]any{"UserName": "alice", "PolicyArn": policyARN})
	callIAM(t, routes, "DetachGroupPolicy", map[string]any{"GroupName": "devs", "PolicyArn": policyARN})
	callIAM(t, routes, "DetachRolePolicy", map[string]any{"RoleName": "app", "PolicyArn": policyARN})
	callIAM(t, routes, "DeletePolicy", map[string]any{"PolicyArn": policyARN})
}

func TestGroupDeleteConflictsAndRecreateCleanup(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	p := iam.New(rs)
	routes := p.Routes()
	callIAM(t, routes, "CreateGroup", map[string]any{"GroupName": "devs"})
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "alice"})
	callIAM(t, routes, "AddUserToGroup", map[string]any{"GroupName": "devs", "UserName": "alice"})
	perr := callIAMErr(t, routes, "DeleteGroup", map[string]any{"GroupName": "devs"})
	assert.Equal(t, "DeleteConflict", perr.Code)
	callIAM(t, routes, "RemoveUserFromGroup", map[string]any{"GroupName": "devs", "UserName": "alice"})

	callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "attached",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})
	policyARN := "arn:aws:iam::000000000000:policy/attached"
	callIAM(t, routes, "AttachGroupPolicy", map[string]any{"GroupName": "devs", "PolicyArn": policyARN})
	perr = callIAMErr(t, routes, "DeleteGroup", map[string]any{"GroupName": "devs"})
	assert.Equal(t, "DeleteConflict", perr.Code)
	callIAM(t, routes, "DetachGroupPolicy", map[string]any{"GroupName": "devs", "PolicyArn": policyARN})

	callIAM(t, routes, "PutGroupPolicy", map[string]any{
		"GroupName":      "devs",
		"PolicyName":     "inline",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*"}]}`,
	})
	perr = callIAMErr(t, routes, "DeleteGroup", map[string]any{"GroupName": "devs"})
	assert.Equal(t, "DeleteConflict", perr.Code)
	callIAM(t, routes, "DeleteGroupPolicy", map[string]any{"GroupName": "devs", "PolicyName": "inline"})

	callIAM(t, routes, "DeleteGroup", map[string]any{"GroupName": "devs"})
	perr = callIAMErr(t, routes, "GetGroup", map[string]any{"GroupName": "devs"})
	assert.Equal(t, "NoSuchEntity", perr.Code)

	// Recreate the same group name: no stale memberships or policies reappear.
	callIAM(t, routes, "CreateGroup", map[string]any{"GroupName": "devs"})
	got := callIAM(t, routes, "GetGroup", map[string]any{"GroupName": "devs"})
	assert.Empty(t, got["Users"].([]map[string]any))
	assert.Empty(t, callIAM(t, routes, "ListGroupPolicies", map[string]any{"GroupName": "devs"})["PolicyNames"].([]string))
	assert.Empty(t, callIAM(t, routes, "ListAttachedGroupPolicies", map[string]any{"GroupName": "devs"})["AttachedPolicies"].([]map[string]any))

	// Residual group-scoped records left by an older state are cleaned up on
	// successful delete and cannot attach to a recreated group.
	ctx := context.Background()
	orphanARN := "arn:aws:iam::000000000000:group/orphans"
	require.NoError(t, rs.Upsert(ctx, "000000000000", store.GlobalRegion, store.ResourceEntry{
		Type: "iam_group_inline_policies", ID: "orphans::stale",
		Data: []byte(`{"RoleName":"other","PolicyName":"stale","PolicyDocument":"{}"}`),
	}))
	require.NoError(t, rs.Upsert(ctx, "000000000000", store.GlobalRegion, store.ResourceEntry{
		Type: "iam_group_attachments", ID: orphanARN + "::arn:aws:iam::000000000000:policy/stale",
		Data: []byte(`{"RoleArn":"arn:aws:iam::000000000000:group/other","PolicyArn":"arn:aws:iam::000000000000:policy/stale"}`),
	}))
	require.NoError(t, rs.Upsert(ctx, "000000000000", store.GlobalRegion, store.ResourceEntry{
		Type: "iam_group_members", ID: "orphans::ghost",
		Data: []byte(`{"GroupName":"other","UserName":"ghost"}`),
	}))
	callIAM(t, routes, "CreateGroup", map[string]any{"GroupName": "orphans"})
	callIAM(t, routes, "DeleteGroup", map[string]any{"GroupName": "orphans"})
	callIAM(t, routes, "CreateGroup", map[string]any{"GroupName": "orphans"})
	assert.Empty(t, callIAM(t, routes, "ListGroupPolicies", map[string]any{"GroupName": "orphans"})["PolicyNames"].([]string))
	assert.Empty(t, callIAM(t, routes, "ListAttachedGroupPolicies", map[string]any{"GroupName": "orphans"})["AttachedPolicies"].([]map[string]any))
	assert.Empty(t, callIAM(t, routes, "GetGroup", map[string]any{"GroupName": "orphans"})["Users"].([]map[string]any))
}

func TestInlinePolicySuffixNamesDoNotLeak(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	p := iam.New(rs)
	routes := p.Routes()
	readDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`
	listDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*"}]}`
	assume := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`

	// Group names where one is a suffix of the other.
	callIAM(t, routes, "CreateGroup", map[string]any{"GroupName": "devs"})
	callIAM(t, routes, "CreateGroup", map[string]any{"GroupName": "mydevs"})
	callIAM(t, routes, "PutGroupPolicy", map[string]any{"GroupName": "devs", "PolicyName": "read", "PolicyDocument": readDoc})
	callIAM(t, routes, "PutGroupPolicy", map[string]any{"GroupName": "mydevs", "PolicyName": "list", "PolicyDocument": listDoc})
	assert.Equal(t, []string{"read"}, callIAM(t, routes, "ListGroupPolicies", map[string]any{"GroupName": "devs"})["PolicyNames"].([]string))
	assert.Equal(t, []string{"list"}, callIAM(t, routes, "ListGroupPolicies", map[string]any{"GroupName": "mydevs"})["PolicyNames"].([]string))

	out := callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": "arn:aws:iam::000000000000:group/devs",
		"ActionNames":     []any{"s3:GetObject", "s3:ListBucket"},
	})
	results := resultDecisions(t, out)
	require.Len(t, results, 2)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])
	assert.Equal(t, "implicitDeny", results[1]["EvalDecision"])

	// Role names where one is a suffix of the other.
	callIAM(t, routes, "CreateRole", map[string]any{"RoleName": "app", "AssumeRolePolicyDocument": assume})
	callIAM(t, routes, "CreateRole", map[string]any{"RoleName": "myapp", "AssumeRolePolicyDocument": assume})
	callIAM(t, routes, "PutRolePolicy", map[string]any{"RoleName": "app", "PolicyName": "read", "PolicyDocument": readDoc})
	callIAM(t, routes, "PutRolePolicy", map[string]any{"RoleName": "myapp", "PolicyName": "list", "PolicyDocument": listDoc})
	assert.Equal(t, []string{"read"}, callIAM(t, routes, "ListRolePolicies", map[string]any{"RoleName": "app"})["PolicyNames"].([]string))
	out = callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": "arn:aws:iam::000000000000:role/app",
		"ActionNames":     []any{"s3:GetObject", "s3:ListBucket"},
	})
	results = resultDecisions(t, out)
	require.Len(t, results, 2)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])
	assert.Equal(t, "implicitDeny", results[1]["EvalDecision"])

	// User names where one is a suffix of the other.
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "alice"})
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "malice"})
	callIAM(t, routes, "PutUserPolicy", map[string]any{"UserName": "alice", "PolicyName": "read", "PolicyDocument": readDoc})
	callIAM(t, routes, "PutUserPolicy", map[string]any{"UserName": "malice", "PolicyName": "list", "PolicyDocument": listDoc})
	assert.Equal(t, []string{"read"}, callIAM(t, routes, "ListUserPolicies", map[string]any{"UserName": "alice"})["PolicyNames"].([]string))
	out = callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": "arn:aws:iam::000000000000:user/alice",
		"ActionNames":     []any{"s3:GetObject", "s3:ListBucket"},
	})
	results = resultDecisions(t, out)
	require.Len(t, results, 2)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])
	assert.Equal(t, "implicitDeny", results[1]["EvalDecision"])
}

func TestListEntitiesForPolicyPagination(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "paged",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})
	policyARN := "arn:aws:iam::000000000000:policy/paged"
	assume := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	callIAM(t, routes, "CreateGroup", map[string]any{"GroupName": "grp"})
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "u1"})
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "u2"})
	callIAM(t, routes, "CreateRole", map[string]any{"RoleName": "r1", "AssumeRolePolicyDocument": assume})
	callIAM(t, routes, "AttachGroupPolicy", map[string]any{"GroupName": "grp", "PolicyArn": policyARN})
	callIAM(t, routes, "AttachUserPolicy", map[string]any{"UserName": "u1", "PolicyArn": policyARN})
	callIAM(t, routes, "AttachUserPolicy", map[string]any{"UserName": "u2", "PolicyArn": policyARN})
	callIAM(t, routes, "AttachRolePolicy", map[string]any{"RoleName": "r1", "PolicyArn": policyARN})

	params := map[string]any{"PolicyArn": policyARN, "MaxItems": float64(1)}
	var seen []string
	for page := 0; page < 10; page++ {
		resp := callIAM(t, routes, "ListEntitiesForPolicy", params)
		for _, g := range resp["PolicyGroups"].([]map[string]any) {
			seen = append(seen, "group:"+g["GroupName"].(string))
		}
		for _, u := range resp["PolicyUsers"].([]map[string]any) {
			seen = append(seen, "user:"+u["UserName"].(string))
		}
		for _, r := range resp["PolicyRoles"].([]map[string]any) {
			seen = append(seen, "role:"+r["RoleName"].(string))
		}
		assert.LessOrEqual(t, len(resp["PolicyGroups"].([]map[string]any))+
			len(resp["PolicyUsers"].([]map[string]any))+
			len(resp["PolicyRoles"].([]map[string]any)), 1)
		if !resp["IsTruncated"].(bool) {
			break
		}
		marker, _ := resp["Marker"].(string)
		require.NotEmpty(t, marker)
		params["Marker"] = marker
	}
	require.ElementsMatch(t, []string{"group:grp", "user:u1", "user:u2", "role:r1"}, seen)
}
