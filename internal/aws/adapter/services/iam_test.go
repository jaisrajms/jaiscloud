package services_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"jaiscloud/internal/aws/adapter/services"
	"jaiscloud/internal/model"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIAMCodecDecodeSimulationMemberLists(t *testing.T) {
	codec := &services.IAMCodec{}
	body := []byte(
		"Action=SimulateCustomPolicy" +
			"&PolicyInputList.member.1=%7B%22Statement%22%3A%5B%5D%7D" +
			"&ActionNames.member.1=s3%3AGetObject" +
			"&ResourceArns.member.1=arn%3Aaws%3As3%3A%3A%3Abucket%2Fkey" +
			"&PermissionsBoundaryPolicyInputList.member.1=%7B%7D" +
			"&ContextEntries.member.1.ContextKeyName=aws%3APrincipalTag%2Fteam" +
			"&ContextEntries.member.1.ContextKeyType=string" +
			"&ContextEntries.member.1.ContextKeyValues.member.1=platform",
	)
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	nr, err := codec.Decode(req, body)
	require.NoError(t, err)
	assert.Equal(t, "SimulateCustomPolicy", nr.Action)
	assert.Equal(t, []any{`{"Statement":[]}`}, nr.Params["PolicyInputList"])
	assert.Equal(t, []any{"s3:GetObject"}, nr.Params["ActionNames"])
	assert.Equal(t, []any{"arn:aws:s3:::bucket/key"}, nr.Params["ResourceArns"])
	assert.Equal(t, []any{"{}"}, nr.Params["PermissionsBoundaryPolicyInputList"])
	entries, ok := nr.Params["ContextEntries"].([]any)
	require.True(t, ok)
	require.Len(t, entries, 1)
	entry := entries[0].(map[string]any)
	assert.Equal(t, "aws:PrincipalTag/team", entry["ContextKeyName"])
	assert.Equal(t, "string", entry["ContextKeyType"])
	assert.Equal(t, []any{"platform"}, entry["ContextKeyValues"])
}

func TestIAMCodecEncodeGroupPoliciesAndSimulation(t *testing.T) {
	codec := &services.IAMCodec{}
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	makeNR := func(action string, params map[string]any) *model.NormalizedRequest {
		return &model.NormalizedRequest{Service: "iam", Action: action, Params: params, Raw: req}
	}

	_, _, attached := codec.Encode(makeNR("ListAttachedGroupPolicies", nil), &model.ProviderResponse{
		HTTPStatus: http.StatusOK,
		Data: map[string]any{
			"AttachedPolicies": []map[string]any{{
				"PolicyName": "read",
				"PolicyArn":  "arn:aws:iam::000000000000:policy/read",
			}},
			"IsTruncated": false,
		},
	})
	xml := string(attached)
	assert.Contains(t, xml, "<AttachedPolicies>")
	assert.Contains(t, xml, "<PolicyName>read</PolicyName>")
	assert.Contains(t, xml, "<PolicyArn>arn:aws:iam::000000000000:policy/read</PolicyArn>")

	_, _, groupPolicy := codec.Encode(makeNR("GetGroupPolicy", nil), &model.ProviderResponse{
		HTTPStatus: http.StatusOK,
		Data: map[string]any{
			"GroupName":      "devs",
			"PolicyName":     "inline",
			"PolicyDocument": `{"Statement":[]}`,
		},
	})
	xml = string(groupPolicy)
	assert.Contains(t, xml, "<GroupName>devs</GroupName>")
	assert.Contains(t, xml, "<PolicyName>inline</PolicyName>")
	assert.Contains(t, xml, "<PolicyDocument>{&quot;Statement&quot;:[]}</PolicyDocument>")

	_, _, entities := codec.Encode(makeNR("ListEntitiesForPolicy", nil), &model.ProviderResponse{
		HTTPStatus: http.StatusOK,
		Data: map[string]any{
			"PolicyGroups": []map[string]any{{"GroupName": "devs", "GroupId": "AGPA1"}},
			"PolicyUsers":  []map[string]any{},
			"PolicyRoles":  []map[string]any{},
			"IsTruncated":  false,
		},
	})
	xml = string(entities)
	assert.Contains(t, xml, "<PolicyGroups>")
	assert.Contains(t, xml, "<GroupName>devs</GroupName>")
	assert.Contains(t, xml, "<GroupId>AGPA1</GroupId>")

	_, _, sim := codec.Encode(makeNR("SimulateCustomPolicy", nil), &model.ProviderResponse{
		HTTPStatus: http.StatusOK,
		Data: map[string]any{
			"EvaluationResults": []map[string]any{{
				"EvalActionName":   "s3:GetObject",
				"EvalResourceName": "arn:aws:s3:::bucket/key",
				"EvalDecision":     "allowed",
				"MatchedStatements": []any{map[string]any{
					"SourcePolicyId":   "arn:aws:iam::000000000000:policy/read",
					"SourcePolicyType": "user-managed",
					"StartLine":        0,
					"EndLine":          0,
				}},
				"MissingContextValues": []any{"aws:PrincipalTag/team"},
			}, {
				"EvalActionName":       "s3:DeleteObject",
				"EvalResourceName":     "arn:aws:s3:::bucket/key",
				"EvalDecision":         "implicitDeny",
				"MatchedStatements":    []any{},
				"MissingContextValues": []any{},
			}},
			"IsTruncated": false,
		},
	})
	xml = string(sim)
	assert.Contains(t, xml, "<EvalActionName>s3:GetObject</EvalActionName>")
	assert.Contains(t, xml, "<EvalResourceName>arn:aws:s3:::bucket/key</EvalResourceName>")
	assert.Contains(t, xml, "<EvalDecision>allowed</EvalDecision>")
	assert.Contains(t, xml, "<MatchedStatements>")
	assert.Contains(t, xml, "<SourcePolicyId>arn:aws:iam::000000000000:policy/read</SourcePolicyId>")
	assert.Contains(t, xml, "<SourcePolicyType>user-managed</SourcePolicyType>")
	assert.Contains(t, xml, "<StartLine>0</StartLine>")
	assert.Contains(t, xml, "<EndLine>0</EndLine>")
	assert.Contains(t, xml, "<MissingContextValues>")
	assert.Contains(t, xml, "<member>aws:PrincipalTag/team</member>")
}
