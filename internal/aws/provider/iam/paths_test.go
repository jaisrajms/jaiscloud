package iam_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIAMEntityPaths verifies that every path-bearing IAM entity returns the
// AWS ARN (which includes the path), echoes the path, and stays addressable by
// both its name and that ARN.
func TestIAMEntityPaths(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	assume := `{"Version":"2012-10-17","Statement":[]}`
	doc := `{"Version":"2012-10-17","Statement":[]}`

	t.Run("role", func(t *testing.T) {
		created := callIAM(t, routes, "CreateRole", map[string]any{
			"RoleName":                 "deploy",
			"AssumeRolePolicyDocument": assume,
			"Path":                     "/engineering/",
		})["Role"].(map[string]any)
		arn := "arn:aws:iam::000000000000:role/engineering/deploy"
		assert.Equal(t, "/engineering/", created["Path"])
		assert.Equal(t, arn, created["Arn"])

		byName := callIAM(t, routes, "GetRole", map[string]any{"RoleName": "deploy"})["Role"].(map[string]any)
		assert.Equal(t, arn, byName["Arn"])
		byARN := callIAM(t, routes, "GetRole", map[string]any{"RoleName": arn})["Role"].(map[string]any)
		assert.Equal(t, "deploy", byARN["RoleName"])

		// A name is unique per account regardless of path, exactly as in AWS.
		perr := callIAMErr(t, routes, "CreateRole", map[string]any{
			"RoleName":                 "deploy",
			"AssumeRolePolicyDocument": assume,
			"Path":                     "/other/",
		})
		assert.Equal(t, "EntityAlreadyExists", perr.Code)
		assert.Equal(t, 409, perr.HTTPStatus)

		// Delete by ARN resolves through the path-bearing identity.
		callIAM(t, routes, "DeleteRole", map[string]any{"RoleName": arn})
		perr = callIAMErr(t, routes, "GetRole", map[string]any{"RoleName": "deploy"})
		assert.Equal(t, "NoSuchEntity", perr.Code)
	})

	t.Run("user", func(t *testing.T) {
		created := callIAM(t, routes, "CreateUser", map[string]any{
			"UserName": "alice",
			"Path":     "/contractors/",
		})["User"].(map[string]any)
		arn := "arn:aws:iam::000000000000:user/contractors/alice"
		assert.Equal(t, "/contractors/", created["Path"])
		assert.Equal(t, arn, created["Arn"])

		byName := callIAM(t, routes, "GetUser", map[string]any{"UserName": "alice"})["User"].(map[string]any)
		assert.Equal(t, arn, byName["Arn"])
		byARN := callIAM(t, routes, "GetUser", map[string]any{"UserName": arn})["User"].(map[string]any)
		assert.Equal(t, "alice", byARN["UserName"])
	})

	t.Run("group", func(t *testing.T) {
		created := callIAM(t, routes, "CreateGroup", map[string]any{
			"GroupName": "admins",
			"Path":      "/ops/",
		})["Group"].(map[string]any)
		arn := "arn:aws:iam::000000000000:group/ops/admins"
		assert.Equal(t, "/ops/", created["Path"])
		assert.Equal(t, arn, created["Arn"])

		byName := callIAM(t, routes, "GetGroup", map[string]any{"GroupName": "admins"})["Group"].(map[string]any)
		assert.Equal(t, arn, byName["Arn"])
		byARN := callIAM(t, routes, "GetGroup", map[string]any{"GroupName": arn})["Group"].(map[string]any)
		assert.Equal(t, "admins", byARN["GroupName"])
	})

	t.Run("instance-profile", func(t *testing.T) {
		created := callIAM(t, routes, "CreateInstanceProfile", map[string]any{
			"InstanceProfileName": "web-profile",
			"Path":                "/apps/",
		})["InstanceProfile"].(map[string]any)
		arn := "arn:aws:iam::000000000000:instance-profile/apps/web-profile"
		assert.Equal(t, "/apps/", created["Path"])
		assert.Equal(t, arn, created["Arn"])

		byName := callIAM(t, routes, "GetInstanceProfile", map[string]any{"InstanceProfileName": "web-profile"})["InstanceProfile"].(map[string]any)
		assert.Equal(t, arn, byName["Arn"])
		byARN := callIAM(t, routes, "GetInstanceProfile", map[string]any{"InstanceProfileName": arn})["InstanceProfile"].(map[string]any)
		assert.Equal(t, "web-profile", byARN["InstanceProfileName"])
	})

	t.Run("policy", func(t *testing.T) {
		created := callIAM(t, routes, "CreatePolicy", map[string]any{
			"PolicyName":     "read-bucket",
			"PolicyDocument": doc,
			"Path":           "/service/",
		})["Policy"].(map[string]any)
		arn := "arn:aws:iam::000000000000:policy/service/read-bucket"
		assert.Equal(t, "/service/", created["Path"])
		assert.Equal(t, arn, created["Arn"])

		// Clients address a policy only by ARN; the returned ARN must resolve.
		got := callIAM(t, routes, "GetPolicy", map[string]any{"PolicyArn": arn})["Policy"].(map[string]any)
		assert.Equal(t, "read-bucket", got["PolicyName"])

		callIAM(t, routes, "DeletePolicy", map[string]any{"PolicyArn": arn})
		perr := callIAMErr(t, routes, "GetPolicy", map[string]any{"PolicyArn": arn})
		assert.Equal(t, "NoSuchEntity", perr.Code)
	})
}

// TestIAMNotFoundIs404 pins the AWS status for NoSuchEntity. The shared store
// helper answers 400 for services (Secrets Manager, CloudWatch Logs) where AWS
// does use 400; IAM is not one of them.
func TestIAMNotFoundIs404(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	cases := []struct {
		action string
		params map[string]any
		code   string
	}{
		{"GetRole", map[string]any{"RoleName": "missing"}, "NoSuchEntity"},
		{"DeleteRole", map[string]any{"RoleName": "missing"}, "NoSuchEntity"},
		{"GetUser", map[string]any{"UserName": "missing"}, "NoSuchEntity"},
		{"GetGroup", map[string]any{"GroupName": "missing"}, "NoSuchEntity"},
		{"GetInstanceProfile", map[string]any{"InstanceProfileName": "missing"}, "NoSuchEntity"},
		{"GetPolicy", map[string]any{"PolicyArn": "arn:aws:iam::000000000000:policy/missing"}, "NoSuchEntity"},
	}
	for _, tc := range cases {
		t.Run(tc.action, func(t *testing.T) {
			perr := callIAMErr(t, routes, tc.action, tc.params)
			assert.Equal(t, tc.code, perr.Code)
			assert.Equal(t, 404, perr.HTTPStatus, "AWS returns 404 for IAM NoSuchEntity")
		})
	}

	// A missing PermissionsBoundary is the same error.
	perr := callIAMErr(t, routes, "CreateRole", map[string]any{
		"RoleName":                 "bounded-missing",
		"AssumeRolePolicyDocument": `{"Version":"2012-10-17","Statement":[]}`,
		"PermissionsBoundary":      "arn:aws:iam::000000000000:policy/absent",
	})
	assert.Equal(t, "NoSuchEntity", perr.Code)
	assert.Equal(t, 404, perr.HTTPStatus)
}

func TestIAMCreateAccessKeyValidatesUserAndQuota(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	perr := callIAMErr(t, routes, "CreateAccessKey", map[string]any{"UserName": "nobody"})
	assert.Equal(t, "NoSuchEntity", perr.Code)
	assert.Equal(t, 404, perr.HTTPStatus)

	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "keyuser"})
	first := callIAM(t, routes, "CreateAccessKey", map[string]any{"UserName": "keyuser"})
	second := callIAM(t, routes, "CreateAccessKey", map[string]any{"UserName": "keyuser"})
	require.NotNil(t, first["AccessKey"])
	require.NotNil(t, second["AccessKey"])

	perr = callIAMErr(t, routes, "CreateAccessKey", map[string]any{"UserName": "keyuser"})
	assert.Equal(t, "LimitExceeded", perr.Code)
	assert.Equal(t, 409, perr.HTTPStatus)

	// Deleting a key frees a slot, matching the two-key quota.
	keyID := first["AccessKey"].(map[string]any)["AccessKeyId"].(string)
	callIAM(t, routes, "DeleteAccessKey", map[string]any{"UserName": "keyuser", "AccessKeyId": keyID})
	callIAM(t, routes, "CreateAccessKey", map[string]any{"UserName": "keyuser"})

	listed := callIAM(t, routes, "ListAccessKeys", map[string]any{"UserName": "keyuser"})
	assert.Len(t, listed["AccessKeyMetadata"], 2)
}

func TestIAMCreateAccessKeyForRootWhenUserNameOmitted(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	resp, err := routes["IAM.CreateAccessKey"](context.Background(), iamNR(map[string]any{}))
	require.NoError(t, err)
	key := resp.Data["AccessKey"].(map[string]any)
	assert.Equal(t, "root", key["UserName"])
}

// TestServiceLinkedRoleCarriesItsPolicy pins AWS's SLR contract: the role is
// created with its AWS service-role policy attached, and an unknown service
// principal is refused instead of inventing a role.
func TestServiceLinkedRoleCarriesItsPolicy(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	created := callIAM(t, routes, "CreateServiceLinkedRole", map[string]any{
		"AWSServiceName": "elasticloadbalancing.amazonaws.com",
	})["Role"].(map[string]any)
	roleName := created["RoleName"].(string)

	attached := callIAM(t, routes, "ListAttachedRolePolicies", map[string]any{"RoleName": roleName})
	policies := attached["AttachedPolicies"].([]map[string]any)
	require.Len(t, policies, 1)
	assert.Equal(t,
		"arn:aws:iam::aws:policy/aws-service-role/AWSElasticLoadBalancingServiceRolePolicy",
		policies[0]["PolicyArn"])

	perr := callIAMErr(t, routes, "CreateServiceLinkedRole", map[string]any{
		"AWSServiceName": "not-a-service.example.com",
	})
	assert.Equal(t, "InvalidInput", perr.Code)
	assert.Equal(t, 400, perr.HTTPStatus)
}
