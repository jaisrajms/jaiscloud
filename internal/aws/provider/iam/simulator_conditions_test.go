package iam_test

import (
	"testing"

	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSimulateCustomPolicyDateAndBinaryConditions(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	dateDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*","Condition":{"DateLessThan":{"aws:CurrentTime":"2020-01-01T00:00:00Z"}}}]}`
	dateParams := map[string]any{
		"PolicyInputList": []any{dateDoc},
		"ActionNames":     []any{"s3:GetObject"},
		"ResourceArns":    []any{"arn:aws:s3:::bucket/key"},
		"ContextEntries": []any{
			map[string]any{"ContextKeyName": "aws:CurrentTime", "ContextKeyValue": "2019-12-31T22:00:00-01:00"},
		},
	}
	out := callIAM(t, routes, "SimulateCustomPolicy", dateParams)
	results := resultDecisions(t, out)
	require.Len(t, results, 1)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])

	// Boundary equality fails DateLessThan.
	dateParams["ContextEntries"] = []any{
		map[string]any{"ContextKeyName": "aws:CurrentTime", "ContextKeyValue": "2020-01-01T00:00:00Z"},
	}
	results = resultDecisions(t, callIAM(t, routes, "SimulateCustomPolicy", dateParams))
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])

	// Epoch context operand before the policy timestamp.
	dateParams["ContextEntries"] = []any{
		map[string]any{"ContextKeyName": "aws:CurrentTime", "ContextKeyValue": "1577836799"},
	}
	results = resultDecisions(t, callIAM(t, routes, "SimulateCustomPolicy", dateParams))
	require.Len(t, results, 1)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])

	// Missing context key is implicitDeny and reported.
	delete(dateParams, "ContextEntries")
	results = resultDecisions(t, callIAM(t, routes, "SimulateCustomPolicy", dateParams))
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])
	assert.Contains(t, results[0]["MissingContextValues"].([]any), "aws:CurrentTime")

	// Malformed date policy operand fails closed.
	dateParams["PolicyInputList"] = []any{`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*","Condition":{"DateLessThan":{"aws:CurrentTime":"not-a-date"}}}]}`}
	dateParams["ContextEntries"] = []any{
		map[string]any{"ContextKeyName": "aws:CurrentTime", "ContextKeyValue": "2019-12-31T00:00:00Z"},
	}
	results = resultDecisions(t, callIAM(t, routes, "SimulateCustomPolicy", dateParams))
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])

	binaryDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*","Condition":{"BinaryEquals":{"aws:SourceVpc":"aGVsbG8="}}}]}`
	binaryParams := map[string]any{
		"PolicyInputList": []any{binaryDoc},
		"ActionNames":     []any{"s3:GetObject"},
		"ResourceArns":    []any{"arn:aws:s3:::bucket/key"},
		"ContextEntries": []any{
			map[string]any{"ContextKeyName": "aws:SourceVpc", "ContextKeyValue": "aGVsbG8="},
		},
	}
	results = resultDecisions(t, callIAM(t, routes, "SimulateCustomPolicy", binaryParams))
	require.Len(t, results, 1)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])

	// Mismatched and malformed base64 context values deny.
	binaryParams["ContextEntries"] = []any{
		map[string]any{"ContextKeyName": "aws:SourceVpc", "ContextKeyValue": "d29ybGQ="},
	}
	results = resultDecisions(t, callIAM(t, routes, "SimulateCustomPolicy", binaryParams))
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])

	binaryParams["ContextEntries"] = []any{
		map[string]any{"ContextKeyName": "aws:SourceVpc", "ContextKeyValue": "aGVsbG8"},
	}
	results = resultDecisions(t, callIAM(t, routes, "SimulateCustomPolicy", binaryParams))
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])

	// Malformed base64 policy operand fails closed.
	binaryParams["PolicyInputList"] = []any{`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*","Condition":{"BinaryEquals":{"aws:SourceVpc":"not base64!!!"}}}]}`}
	results = resultDecisions(t, callIAM(t, routes, "SimulateCustomPolicy", binaryParams))
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])
}

func TestSimulatePrincipalPolicyDateAndBinaryConditions(t *testing.T) {
	p := iam.New(store.NewMemoryResourceStore())
	routes := p.Routes()
	assume := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	role := callIAM(t, routes, "CreateRole", map[string]any{
		"RoleName":                 "condition-role",
		"AssumeRolePolicyDocument": assume,
	})
	roleARN := role["Role"].(map[string]any)["Arn"].(string)

	callIAM(t, routes, "PutRolePolicy", map[string]any{
		"RoleName":   "condition-role",
		"PolicyName": "conditional-access",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*",
			 "Condition":{
				"DateGreaterThanEquals":{"aws:CurrentTime":"2020-01-01T00:00:00Z"},
				"BinaryEquals":{"aws:SourceVpc":"AQIDBA=="}
			 }},
			{"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/secret/*",
			 "Condition":{"DateLessThan":{"aws:CurrentTime":"2021-01-01T00:00:00Z"}}}
		]}`,
	})

	baseParams := func(contextEntries []any, resources ...any) map[string]any {
		return map[string]any{
			"PolicySourceArn": roleARN,
			"ActionNames":     []any{"s3:GetObject"},
			"ResourceArns":    resources,
			"ContextEntries":  contextEntries,
		}
	}

	// Date boundary/order and binary match combine in one allow statement;
	// the explicit Deny statement applies to the secret resource.
	entries := []any{
		map[string]any{"ContextKeyName": "aws:CurrentTime", "ContextKeyValue": "2020-06-01T00:00:00Z"},
		map[string]any{"ContextKeyName": "aws:SourceVpc", "ContextKeyValue": "AQIDBA=="},
	}
	out := callIAM(t, routes, "SimulatePrincipalPolicy", baseParams(entries,
		"arn:aws:s3:::bucket/public/key", "arn:aws:s3:::bucket/secret/key"))
	results := resultDecisions(t, out)
	require.Len(t, results, 2)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])
	assert.Equal(t, "explicitDeny", results[1]["EvalDecision"])

	// Epoch context operand equal to the DateGreaterThanEquals boundary allows.
	entries = []any{
		map[string]any{"ContextKeyName": "aws:CurrentTime", "ContextKeyValue": "1577836800"},
		map[string]any{"ContextKeyName": "aws:SourceVpc", "ContextKeyValue": "AQIDBA=="},
	}
	results = resultDecisions(t, callIAM(t, routes, "SimulatePrincipalPolicy", baseParams(entries,
		"arn:aws:s3:::bucket/public/key")))
	require.Len(t, results, 1)
	assert.Equal(t, "allowed", results[0]["EvalDecision"])

	// Before the date boundary and mismatched base64 both deny.
	entries = []any{
		map[string]any{"ContextKeyName": "aws:CurrentTime", "ContextKeyValue": "2019-12-31T23:59:59Z"},
		map[string]any{"ContextKeyName": "aws:SourceVpc", "ContextKeyValue": "AQIDBA=="},
	}
	results = resultDecisions(t, callIAM(t, routes, "SimulatePrincipalPolicy", baseParams(entries,
		"arn:aws:s3:::bucket/public/key")))
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])

	entries = []any{
		map[string]any{"ContextKeyName": "aws:CurrentTime", "ContextKeyValue": "2020-06-01T00:00:00Z"},
		map[string]any{"ContextKeyName": "aws:SourceVpc", "ContextKeyValue": "d29ybGQ="},
	}
	results = resultDecisions(t, callIAM(t, routes, "SimulatePrincipalPolicy", baseParams(entries,
		"arn:aws:s3:::bucket/public/key")))
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])

	// Missing keys are reported and deny.
	entries = []any{
		map[string]any{"ContextKeyName": "aws:CurrentTime", "ContextKeyValue": "2020-06-01T00:00:00Z"},
	}
	results = resultDecisions(t, callIAM(t, routes, "SimulatePrincipalPolicy", baseParams(entries,
		"arn:aws:s3:::bucket/public/key")))
	require.Len(t, results, 1)
	assert.Equal(t, "implicitDeny", results[0]["EvalDecision"])
	assert.Contains(t, results[0]["MissingContextValues"].([]any), "aws:SourceVpc")
}
