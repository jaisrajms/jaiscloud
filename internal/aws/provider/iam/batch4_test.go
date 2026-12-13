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

func callIAMErr(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) *model.ProviderError {
	t.Helper()
	_, err := routes["IAM."+action](context.Background(), iamNR(params))
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	return perr
}

func TestServiceLinkedRoleRoundTrip(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	created := callIAM(t, routes, "CreateServiceLinkedRole", map[string]any{
		"AWSServiceName": "elasticloadbalancing.amazonaws.com",
	})
	role := created["Role"].(map[string]any)
	assert.Equal(t, "AWSServiceRoleForElasticLoadBalancing", role["RoleName"])
	assert.Equal(t, "/aws-service-role/elasticloadbalancing.amazonaws.com/", role["Path"])
	assert.Equal(t, "arn:aws:iam::000000000000:role/aws-service-role/elasticloadbalancing.amazonaws.com/AWSServiceRoleForElasticLoadBalancing", role["Arn"])
	assert.Contains(t, role["AssumeRolePolicyDocument"], "elasticloadbalancing.amazonaws.com")
	assert.NotEmpty(t, role["RoleId"])
	assert.NotEmpty(t, role["Description"])
	assert.NotEmpty(t, role["CreateDate"])

	// GetRole accepts the bare RoleName even though the stored key is the
	// service-path ARN.
	got := callIAM(t, routes, "GetRole", map[string]any{"RoleName": "AWSServiceRoleForElasticLoadBalancing"})
	assert.Equal(t, role["Arn"], got["Role"].(map[string]any)["Arn"])

	// A second create for the same service is InvalidInput, not a second role.
	perr := callIAMErr(t, routes, "CreateServiceLinkedRole", map[string]any{
		"AWSServiceName": "elasticloadbalancing.amazonaws.com",
	})
	assert.Equal(t, "InvalidInput", perr.Code)
	assert.Contains(t, perr.Message, "has been taken in this account")

	del := callIAM(t, routes, "DeleteServiceLinkedRole", map[string]any{
		"RoleName": "AWSServiceRoleForElasticLoadBalancing",
	})
	assert.NotEmpty(t, del["DeletionTaskId"])

	status := callIAM(t, routes, "GetServiceLinkedRoleDeletionStatus", map[string]any{
		"DeletionTaskId": del["DeletionTaskId"],
	})
	assert.Equal(t, "SUCCEEDED", status["Status"])

	perr = callIAMErr(t, routes, "GetRole", map[string]any{"RoleName": "AWSServiceRoleForElasticLoadBalancing"})
	assert.Equal(t, "NoSuchEntity", perr.Code)
}

func TestServiceLinkedRoleCustomSuffix(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	created := callIAM(t, routes, "CreateServiceLinkedRole", map[string]any{
		"AWSServiceName": "autoscaling.amazonaws.com",
		"CustomSuffix":   "custom",
	})
	role := created["Role"].(map[string]any)
	assert.Equal(t, "AWSServiceRoleForAutoScaling_custom", role["RoleName"])
	assert.Equal(t, "/aws-service-role/autoscaling.amazonaws.com/", role["Path"])

	got := callIAM(t, routes, "GetRole", map[string]any{"RoleName": "AWSServiceRoleForAutoScaling_custom"})
	assert.Equal(t, role["Arn"], got["Role"].(map[string]any)["Arn"])
}

func TestPolicyTags(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	doc := `{"Version":"2012-10-17","Statement":[]}`

	created := callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "tagged",
		"PolicyDocument": doc,
		"Tags": []any{
			map[string]any{"Key": "env", "Value": "prod"},
		},
	})
	arn := created["Policy"].(map[string]any)["Arn"].(string)

	got := callIAM(t, routes, "GetPolicy", map[string]any{"PolicyArn": arn})
	tags := got["Policy"].(map[string]any)["Tags"].([]map[string]any)
	require.Len(t, tags, 1)
	assert.Equal(t, "env", tags[0]["Key"])

	callIAM(t, routes, "TagPolicy", map[string]any{
		"PolicyArn": arn,
		"Tags": []any{
			map[string]any{"Key": "team", "Value": "db"},
		},
	})
	listed := callIAM(t, routes, "ListPolicyTags", map[string]any{"PolicyArn": arn})
	tags = listed["Tags"].([]map[string]any)
	require.Len(t, tags, 2)
	assert.False(t, listed["IsTruncated"].(bool))

	// ListPolicies keeps omitting tags.
	policyList := callIAM(t, routes, "ListPolicies", map[string]any{"Scope": "Local"})["Policies"].([]map[string]any)
	require.Len(t, policyList, 1)
	_, hasTags := policyList[0]["Tags"]
	assert.False(t, hasTags)

	callIAM(t, routes, "UntagPolicy", map[string]any{
		"PolicyArn": arn,
		"TagKeys":   []any{"env"},
	})
	listed = callIAM(t, routes, "ListPolicyTags", map[string]any{"PolicyArn": arn})
	tags = listed["Tags"].([]map[string]any)
	require.Len(t, tags, 1)
	assert.Equal(t, "team", tags[0]["Key"])

	// AWS-managed policies are read-only.
	perr := callIAMErr(t, routes, "TagPolicy", map[string]any{
		"PolicyArn": "arn:aws:iam::aws:policy/ReadOnlyAccess",
		"Tags":      []any{map[string]any{"Key": "a", "Value": "b"}},
	})
	assert.Equal(t, "AccessDenied", perr.Code)

	perr = callIAMErr(t, routes, "TagPolicy", map[string]any{
		"PolicyArn": "arn:aws:iam::000000000000:policy/missing",
	})
	assert.Equal(t, "NoSuchEntity", perr.Code)
}

func TestInstanceProfileTags(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	created := callIAM(t, routes, "CreateInstanceProfile", map[string]any{
		"InstanceProfileName": "tagged-profile",
		"Tags": []any{
			map[string]any{"Key": "env", "Value": "prod"},
		},
	})
	// The codec flattens tags into key/value members, the provider model is a map.
	ip := created["InstanceProfile"].(map[string]any)
	tags := ip["Tags"].([]map[string]any)
	require.Len(t, tags, 1)

	callIAM(t, routes, "TagInstanceProfile", map[string]any{
		"InstanceProfileName": "tagged-profile",
		"Tags": []any{
			map[string]any{"Key": "team", "Value": "db"},
		},
	})
	listed := callIAM(t, routes, "ListInstanceProfileTags", map[string]any{
		"InstanceProfileName": "tagged-profile",
	})
	assert.Len(t, listed["Tags"].([]map[string]any), 2)

	callIAM(t, routes, "UntagInstanceProfile", map[string]any{
		"InstanceProfileName": "tagged-profile",
		"TagKeys":             []any{"env"},
	})
	got := callIAM(t, routes, "GetInstanceProfile", map[string]any{
		"InstanceProfileName": "tagged-profile",
	})
	assert.Len(t, got["InstanceProfile"].(map[string]any)["Tags"].([]map[string]any), 1)

	// List keeps omitting tags.
	profiles := callIAM(t, routes, "ListInstanceProfiles", map[string]any{})["InstanceProfiles"].([]map[string]any)
	require.Len(t, profiles, 1)
	_, hasTags := profiles[0]["Tags"]
	assert.False(t, hasTags)
}
