package iam_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func resultDecisions(t *testing.T, data map[string]any) []map[string]any {
	t.Helper()
	results, ok := data["EvaluationResults"].([]map[string]any)
	require.True(t, ok, "EvaluationResults shape: %T", data["EvaluationResults"])
	return results
}

func TestSimulateCustomPolicyUsesEvaluator(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	doc := `{"Version":"2012-10-17","Statement":[{"Sid":"Read","Effect":"Allow","Action":"s3:Get*","Resource":"arn:aws:s3:::bucket/*"}]}`
	denyDoc := `{"Version":"2012-10-17","Statement":[{"Sid":"DenySecret","Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/secret/*"}]}`

	out := callIAM(t, routes, "SimulateCustomPolicy", map[string]any{
		"PolicyInputList": []any{doc, denyDoc},
		"ActionNames":     []any{"s3:GetObject", "s3:PutObject"},
		"ResourceArns":    []any{"arn:aws:s3:::bucket/public/key", "arn:aws:s3:::bucket/secret/key"},
	})
	results := resultDecisions(t, out)
	require.Len(t, results, 4)
	assert.Equal(t, "s3:GetObject", results[0]["EvalActionName"])
	assert.Equal(t, "arn:aws:s3:::bucket/public/key", results[0]["EvalResourceName"])
	assert.Equal(t, "allowed", results[0]["EvalDecision"])
	assert.NotEmpty(t, results[0]["MatchedStatements"])
	assert.Equal(t, []any{}, results[0]["MissingContextValues"])
	assert.Equal(t, "explicitDeny", results[1]["EvalDecision"])
	assert.Equal(t, "implicitDeny", results[2]["EvalDecision"])
	assert.Equal(t, "implicitDeny", results[3]["EvalDecision"])
	assert.False(t, out["IsTruncated"].(bool))

	empty := callIAM(t, routes, "SimulateCustomPolicy", map[string]any{
		"ActionNames": []any{"s3:GetObject"},
	})
	results = resultDecisions(t, empty)
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])
	assert.Equal(t, "*", results[0]["EvalResourceName"])

	_, err := routes["IAM.SimulateCustomPolicy"](context.Background(), iamNR(map[string]any{
		"PolicyInputList": []any{`{"Statement":[`},
		"ActionNames":     []any{"s3:GetObject"},
	}))
	require.Error(t, err)
	perr, ok := err.(interface{ Error() string })
	require.True(t, ok)
	assert.Contains(t, perr.Error(), "MalformedPolicyDocument")
}

func TestSimulateCustomPolicyConditionsAndContext(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/${aws:username}/*","Condition":{"StringEquals":{"aws:PrincipalTag/team":"platform"}}}]}`
	params := map[string]any{
		"PolicyInputList": []any{doc},
		"ActionNames":     []any{"s3:GetObject"},
		"ResourceArns":    []any{"arn:aws:s3:::bucket/alice/file"},
		"ContextEntries": []any{
			map[string]any{"ContextKeyName": "aws:username", "ContextKeyValues": []any{"alice"}},
			map[string]any{"ContextKeyName": "aws:PrincipalTag/team", "ContextKeyValue": "platform"},
		},
	}
	out := callIAM(t, routes, "SimulateCustomPolicy", params)
	results := resultDecisions(t, out)
	require.Len(t, results, 1)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])

	params["ContextEntries"] = []any{
		map[string]any{"ContextKeyName": "aws:username", "ContextKeyValues": []any{"alice"}},
	}
	out = callIAM(t, routes, "SimulateCustomPolicy", params)
	results = resultDecisions(t, out)
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])
	missing := results[0]["MissingContextValues"].([]any)
	assert.Contains(t, missing, "aws:PrincipalTag/team")
}

func TestSimulateCustomPolicyMalformedAndUnsupportedCondition(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	out := callIAM(t, routes, "SimulateCustomPolicy", map[string]any{
		"PolicyInputList": []any{`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}}]}`},
		"ActionNames":     []any{"s3:GetObject"},
	})
	results := resultDecisions(t, out)
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])

	out = callIAM(t, routes, "SimulateCustomPolicy", map[string]any{
		"PolicyInputList": []any{`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`},
		"ActionNames":     []any{"s3:GetObject"},
		"PermissionsBoundaryPolicyInputList": []any{
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"ec2:*","Resource":"*"}]}`,
		},
	})
	results = resultDecisions(t, out)
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])
}

func TestSimulatePrincipalPolicyCollectsRolePoliciesAndManagedCatalog(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	assume := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	role := callIAM(t, routes, "CreateRole", map[string]any{
		"RoleName":                 "app-role",
		"AssumeRolePolicyDocument": assume,
	})
	roleARN := role["Role"].(map[string]any)["Arn"].(string)

	callIAM(t, routes, "PutRolePolicy", map[string]any{
		"RoleName":       "app-role",
		"PolicyName":     "inline-read",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})
	callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "managed-write",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"*"}]}`,
	})
	callIAM(t, routes, "AttachRolePolicy", map[string]any{
		"RoleName":  "app-role",
		"PolicyArn": "arn:aws:iam::000000000000:policy/managed-write",
	})

	out := callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": roleARN,
		"ActionNames":     []any{"s3:GetObject", "s3:PutObject", "s3:DeleteObject"},
		"ResourceArns":    []any{"arn:aws:s3:::bucket/key"},
	})
	results := resultDecisions(t, out)
	require.Len(t, results, 3)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])
	assert.Equal(t, "allowed", results[1]["EvalDecision"])
	assert.Equal(t, "implicitDeny", results[2]["EvalDecision"])

	// Additional policies supplied to simulation act as identity policies.
	out = callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": roleARN,
		"PolicyInputList": []any{`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:DeleteObject","Resource":"*"}]}`},
		"ActionNames":     []any{"s3:DeleteObject"},
	})
	results = resultDecisions(t, out)
	require.Len(t, results, 1)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])

	// Attaching an AWS managed policy resolves its embedded document.
	callIAM(t, routes, "AttachRolePolicy", map[string]any{
		"RoleName":  "app-role",
		"PolicyArn": "arn:aws:iam::aws:policy/AdministratorAccess",
	})
	out = callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": roleARN,
		"ActionNames":     []any{"iam:CreateUser"},
	})
	results = resultDecisions(t, out)
	require.Len(t, results, 1)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])
}

func TestSimulatePrincipalPolicyUserGroupAndBoundary(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	user := callIAM(t, routes, "CreateUser", map[string]any{"UserName": "alice"})
	userARN := user["User"].(map[string]any)["Arn"].(string)
	callIAM(t, routes, "CreateGroup", map[string]any{"GroupName": "devs"})
	callIAM(t, routes, "AddUserToGroup", map[string]any{"GroupName": "devs", "UserName": "alice"})

	callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "group-managed",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*"}]}`,
	})
	callIAM(t, routes, "AttachGroupPolicy", map[string]any{
		"GroupName": "devs",
		"PolicyArn": "arn:aws:iam::000000000000:policy/group-managed",
	})
	callIAM(t, routes, "PutGroupPolicy", map[string]any{
		"GroupName":      "devs",
		"PolicyName":     "group-inline",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})
	callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "user-inline-managed",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"ec2:DescribeInstances","Resource":"*"}]}`,
	})
	callIAM(t, routes, "AttachUserPolicy", map[string]any{
		"UserName":  "alice",
		"PolicyArn": "arn:aws:iam::000000000000:policy/user-inline-managed",
	})

	out := callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": userARN,
		"ActionNames":     []any{"s3:ListBucket", "s3:GetObject", "ec2:DescribeInstances", "s3:DeleteObject"},
	})
	results := resultDecisions(t, out)
	require.Len(t, results, 4)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])
	assert.Equal(t, "allowed", results[1]["EvalDecision"])
	assert.Equal(t, "allowed", results[2]["EvalDecision"])
	assert.Equal(t, "implicitDeny", results[3]["EvalDecision"])

	// Permissions boundary intersects the identity grants.
	callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "boundary-get",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})
	callIAM(t, routes, "PutUserPermissionsBoundary", map[string]any{
		"UserName":            "alice",
		"PermissionsBoundary": "arn:aws:iam::000000000000:policy/boundary-get",
	})
	out = callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": userARN,
		"ActionNames":     []any{"s3:GetObject", "s3:ListBucket"},
	})
	results = resultDecisions(t, out)
	require.Len(t, results, 2)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])
	assert.Equal(t, "implicitDeny", results[1]["EvalDecision"])

	// PermissionsBoundaryPolicyInputList overrides the attached boundary.
	out = callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": userARN,
		"ActionNames":     []any{"s3:GetObject", "s3:ListBucket"},
		"PermissionsBoundaryPolicyInputList": []any{
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*"}]}`,
		},
	})
	results = resultDecisions(t, out)
	require.Len(t, results, 2)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])
	assert.Equal(t, "allowed", results[1]["EvalDecision"])
}

func TestSimulatePrincipalPolicyResourcePolicyAndErrors(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "alice"})
	userARN := "arn:aws:iam::000000000000:user/alice"

	out := callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": userARN,
		"ActionNames":     []any{"s3:GetObject"},
		"ResourceArns":    []any{"arn:aws:s3:::bucket/key"},
		"ResourceOwner":   "000000000000",
		"ResourcePolicy":  `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"` + userARN + `"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}`,
	})
	results := resultDecisions(t, out)
	require.Len(t, results, 1)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])

	// A same-account grant to the account principal delegates to identity
	// policies; without an identity allow it does not grant access.
	out = callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": userARN,
		"ActionNames":     []any{"s3:GetObject"},
		"ResourceArns":    []any{"arn:aws:s3:::bucket/key"},
		"ResourceOwner":   "000000000000",
		"ResourcePolicy":  `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"000000000000"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}`,
	})
	results = resultDecisions(t, out)
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])

	// Cross-account resource policy allow is not sufficient without identity allow.
	out = callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": userARN,
		"ActionNames":     []any{"s3:GetObject"},
		"ResourceArns":    []any{"arn:aws:s3:::bucket/key"},
		"ResourceOwner":   "999999999999",
		"ResourcePolicy":  `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"000000000000"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}`,
	})
	results = resultDecisions(t, out)
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])

	_, err := routes["IAM.SimulatePrincipalPolicy"](context.Background(), iamNR(map[string]any{
		"PolicySourceArn": "arn:aws:iam::000000000000:role/missing",
		"ActionNames":     []any{"s3:GetObject"},
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "NoSuchEntity")
}

func TestSimulatePrincipalPolicyUsesDefaultPolicyVersion(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	assume := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	role := callIAM(t, routes, "CreateRole", map[string]any{"RoleName": "versioned", "AssumeRolePolicyDocument": assume})
	roleARN := role["Role"].(map[string]any)["Arn"].(string)
	created := callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "versioned-policy",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})
	policyARN := created["Policy"].(map[string]any)["Arn"].(string)
	callIAM(t, routes, "AttachRolePolicy", map[string]any{"RoleName": "versioned", "PolicyArn": policyARN})
	callIAM(t, routes, "CreatePolicyVersion", map[string]any{
		"PolicyArn":      policyARN,
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*"}]}`,
		"SetAsDefault":   "true",
	})
	out := callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": roleARN,
		"ActionNames":     []any{"s3:GetObject", "s3:ListBucket"},
	})
	results := resultDecisions(t, out)
	require.Len(t, results, 2)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])
	assert.Equal(t, "allowed", results[1]["EvalDecision"])
}

func TestSimulatePoliciesCompatibility(t *testing.T) {
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:Get*","Resource":"*"}]}`
	deny := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::secret/*"}]}`
	results := iam.SimulatePolicies([]string{doc, deny, "{bad"}, []string{"s3:GetObject", "s3:PutObject"}, []string{"arn:aws:s3:::public/k", "arn:aws:s3:::secret/k"})
	require.Len(t, results, 4)
	assert.Equal(t, "allowed", results[0].EvalDecision)
	assert.Equal(t, "explicitDeny", results[1].EvalDecision)
	assert.Equal(t, "implicitDeny", results[2].EvalDecision)
	assert.Equal(t, "implicitDeny", results[3].EvalDecision)
}

func TestSimulatePrincipalPolicyARNResolutionPathAndBoundary(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "alice"})

	// Foreign-account ARN must not resolve to a local same-named user.
	_, err := routes["IAM.SimulatePrincipalPolicy"](context.Background(), iamNR(map[string]any{
		"PolicySourceArn": "arn:aws:iam::999999999999:user/alice",
		"ActionNames":     []any{"s3:GetObject"},
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "NoSuchEntity")

	assume := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "all-s3",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`,
	})
	callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "boundary-read",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})
	role := callIAM(t, routes, "CreateRole", map[string]any{
		"RoleName":                 "deploy",
		"Path":                     "/team/",
		"AssumeRolePolicyDocument": assume,
	})
	roleARN := role["Role"].(map[string]any)["Arn"].(string)
	require.Equal(t, "arn:aws:iam::000000000000:role/team/deploy", roleARN)
	callIAM(t, routes, "AttachRolePolicy", map[string]any{
		"RoleName": "deploy", "PolicyArn": "arn:aws:iam::000000000000:policy/all-s3",
	})

	// Path-mismatched ARN must not resolve to the same-named role.
	_, err = routes["IAM.SimulatePrincipalPolicy"](context.Background(), iamNR(map[string]any{
		"PolicySourceArn": "arn:aws:iam::000000000000:role/deploy",
		"ActionNames":     []any{"s3:GetObject"},
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "NoSuchEntity")

	out := callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": roleARN,
		"ActionNames":     []any{"s3:GetObject"},
	})
	results := resultDecisions(t, out)
	require.Len(t, results, 1)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])

	// Boundary on a path-named entity is resolved by exact ARN.
	bounded := callIAM(t, routes, "CreateRole", map[string]any{
		"RoleName":                 "bounded",
		"Path":                     "/ops/",
		"AssumeRolePolicyDocument": assume,
		"PermissionsBoundary":      "arn:aws:iam::000000000000:policy/boundary-read",
	})
	boundedARN := bounded["Role"].(map[string]any)["Arn"].(string)
	require.Equal(t, "arn:aws:iam::000000000000:role/ops/bounded", boundedARN)
	callIAM(t, routes, "AttachRolePolicy", map[string]any{
		"RoleName": "bounded", "PolicyArn": "arn:aws:iam::000000000000:policy/all-s3",
	})
	out = callIAM(t, routes, "SimulatePrincipalPolicy", map[string]any{
		"PolicySourceArn": boundedARN,
		"ActionNames":     []any{"s3:GetObject", "s3:PutObject"},
	})
	results = resultDecisions(t, out)
	require.Len(t, results, 2)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])
	assert.Equal(t, "implicitDeny", results[1]["EvalDecision"])

	_, err = routes["IAM.SimulatePrincipalPolicy"](context.Background(), iamNR(map[string]any{
		"PolicySourceArn": "arn:aws:iam::000000000000:role/bounded",
		"ActionNames":     []any{"s3:GetObject"},
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "NoSuchEntity")
}

func TestSimulatePrincipalPolicyCorruptBoundaryPolicyFailsClosed(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	p := iam.New(rs)
	routes := p.Routes()
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "bounded-user"})
	callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "user-boundary",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})
	boundaryARN := "arn:aws:iam::000000000000:policy/user-boundary"
	callIAM(t, routes, "PutUserPermissionsBoundary", map[string]any{
		"UserName": "bounded-user", "PermissionsBoundary": boundaryARN,
	})
	require.NoError(t, rs.Upsert(context.Background(), "000000000000", store.GlobalRegion, store.ResourceEntry{
		Type: "iam_policies",
		ID:   boundaryARN,
		Data: []byte("{corrupt"),
	}))
	_, err := routes["IAM.SimulatePrincipalPolicy"](context.Background(), iamNR(map[string]any{
		"PolicySourceArn": "arn:aws:iam::000000000000:user/bounded-user",
		"ActionNames":     []any{"s3:GetObject"},
	}))
	require.Error(t, err)
}

func TestSimulatePrincipalPolicyCorruptDefaultVersionFailsClosed(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	p := iam.New(rs)
	routes := p.Routes()
	assume := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	role := callIAM(t, routes, "CreateRole", map[string]any{"RoleName": "versioned-role", "AssumeRolePolicyDocument": assume})
	roleARN := role["Role"].(map[string]any)["Arn"].(string)
	created := callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "versioned-policy",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})
	policyARN := created["Policy"].(map[string]any)["Arn"].(string)
	callIAM(t, routes, "AttachRolePolicy", map[string]any{"RoleName": "versioned-role", "PolicyArn": policyARN})
	require.NoError(t, rs.Upsert(context.Background(), "000000000000", store.GlobalRegion, store.ResourceEntry{
		Type: "iam_policy_version",
		ID:   policyARN + "|v1",
		Data: []byte("{corrupt"),
	}))
	_, err := routes["IAM.SimulatePrincipalPolicy"](context.Background(), iamNR(map[string]any{
		"PolicySourceArn": roleARN,
		"ActionNames":     []any{"s3:GetObject"},
	}))
	require.Error(t, err)
}
