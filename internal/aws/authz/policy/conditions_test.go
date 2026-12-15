package policy

import (
	"encoding/json"
	"strings"
	"testing"
)

func evaluateCondition(t *testing.T, operator, key string, policyValues any, context map[string]any) Decision {
	t.Helper()
	doc := map[string]any{
		"Version": "2012-10-17",
		"Statement": []any{map[string]any{
			"Effect":   "Allow",
			"Action":   "s3:GetObject",
			"Resource": "arn:aws:s3:::bucket/key",
			"Condition": map[string]any{
				operator: map[string]any{key: policyValues},
			},
		}},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseDocument(string(raw))
	if err != nil {
		t.Fatalf("ParseDocument: %v", err)
	}
	ctx, err := NewMapContext(context)
	if err != nil {
		t.Fatal(err)
	}
	return (&Evaluator{}).Evaluate(EvaluationInput{
		Request: Request{
			Action:   "s3:GetObject",
			Resource: "arn:aws:s3:::bucket/key",
			Context:  ctx,
		},
		Identity: IdentityPolicies{
			Identity: []Policy{{
				Identity: PolicyIdentity{Kind: PolicyKindInline, Name: "condition-test"},
				Document: parsed,
			}},
		},
	})
}

func TestConditionOperators(t *testing.T) {
	cases := []struct {
		name         string
		operator     string
		key          string
		policyValues any
		context      map[string]any
		wantAllowed  bool
	}{
		// String operators
		{"string equals", "StringEquals", "aws:username", "alice", map[string]any{"aws:username": "alice"}, true},
		{"string equals mismatch", "StringEquals", "aws:username", "alice", map[string]any{"aws:username": "bob"}, false},
		{"string equals array any", "StringEquals", "aws:username", []string{"alice", "bob"}, map[string]any{"aws:username": "bob"}, true},
		{"string not equals", "StringNotEquals", "aws:username", "alice", map[string]any{"aws:username": "bob"}, true},
		{"string not equals fails", "StringNotEquals", "aws:username", []string{"alice", "bob"}, map[string]any{"aws:username": "bob"}, false},
		{"string equals ignore case", "StringEqualsIgnoreCase", "aws:username", "Alice", map[string]any{"aws:username": "alice"}, true},
		{"string not equals ignore case", "StringNotEqualsIgnoreCase", "aws:username", "ALICE", map[string]any{"aws:username": "bob"}, true},
		{"string not equals ignore case fails", "StringNotEqualsIgnoreCase", "aws:username", "ALICE", map[string]any{"aws:username": "alice"}, false},
		{"string like star", "StringLike", "s3:prefix", "home/*", map[string]any{"s3:prefix": "home/alice/docs"}, true},
		{"string like question", "StringLike", "s3:prefix", "home/????????", map[string]any{"s3:prefix": "home/12345678"}, true},
		{"string like false", "StringNotLike", "s3:prefix", "home/*", map[string]any{"s3:prefix": "public/file"}, true},
		{"string like negated false", "StringNotLike", "s3:prefix", "home/*", map[string]any{"s3:prefix": "home/file"}, false},
		{"string not equals multivalued all differ", "StringNotEquals", "aws:TagKeys", "secret", map[string]any{"aws:TagKeys": []string{"a", "b"}}, true},
		{"string not equals multivalued one matches", "StringNotEquals", "aws:TagKeys", "secret", map[string]any{"aws:TagKeys": []string{"a", "secret"}}, false},

		// Numeric operators
		{"numeric equals int", "NumericEquals", "s3:max-keys", 10, map[string]any{"s3:max-keys": 10}, true},
		{"numeric equals decimal", "NumericEquals", "s3:max-keys", "10.5", map[string]any{"s3:max-keys": 10.5}, true},
		{"numeric not equals", "NumericNotEquals", "s3:max-keys", "10", map[string]any{"s3:max-keys": 11}, true},
		{"numeric not equals fails", "NumericNotEquals", "s3:max-keys", "10", map[string]any{"s3:max-keys": 10}, false},
		{"numeric less than", "NumericLessThan", "s3:max-keys", 20, map[string]any{"s3:max-keys": 10}, true},
		{"numeric less than false", "NumericLessThan", "s3:max-keys", 10, map[string]any{"s3:max-keys": 10}, false},
		{"numeric less than equals", "NumericLessThanEquals", "s3:max-keys", 10, map[string]any{"s3:max-keys": 10}, true},
		{"numeric greater than", "NumericGreaterThan", "s3:max-keys", -1, map[string]any{"s3:max-keys": 0}, true},
		{"numeric greater than equals", "NumericGreaterThanEquals", "s3:max-keys", 0, map[string]any{"s3:max-keys": 0}, true},
		{"numeric invalid context false", "NumericNotEquals", "s3:max-keys", 10, map[string]any{"s3:max-keys": "many"}, false},

		// ARN operators
		{"arn equals", "ArnEquals", "aws:SourceArn", "arn:aws:s3:::bucket", map[string]any{"aws:SourceArn": "arn:aws:s3:::bucket"}, true},
		{"arn equals mismatch", "ArnEquals", "aws:SourceArn", "arn:aws:s3:::bucket", map[string]any{"aws:SourceArn": "arn:aws:s3:::other"}, false},
		{"arn not equals", "ArnNotEquals", "aws:SourceArn", "arn:aws:s3:::bucket", map[string]any{"aws:SourceArn": "arn:aws:s3:::other"}, true},
		{"arn like wildcard", "ArnLike", "aws:SourceArn", "arn:aws:s3:::bucket/*", map[string]any{"aws:SourceArn": "arn:aws:s3:::bucket/key"}, true},
		{"arn like account wildcard", "ArnLike", "aws:SourceArn", "arn:aws:sqs:us-east-1:*:queue", map[string]any{"aws:SourceArn": "arn:aws:sqs:us-east-1:123456789012:queue"}, true},
		{"arn not like", "ArnNotLike", "aws:SourceArn", "arn:aws:s3:::bucket/*", map[string]any{"aws:SourceArn": "arn:aws:sqs:us-east-1:123456789012:queue"}, true},
		{"arn not like fails", "ArnNotLike", "aws:SourceArn", "arn:aws:s3:::bucket/*", map[string]any{"aws:SourceArn": "arn:aws:s3:::bucket/key"}, false},

		// Bool and Null
		{"bool true", "Bool", "aws:SecureTransport", "true", map[string]any{"aws:SecureTransport": true}, true},
		{"bool false", "Bool", "aws:SecureTransport", "false", map[string]any{"aws:SecureTransport": false}, true},
		{"bool mismatch", "Bool", "aws:SecureTransport", "true", map[string]any{"aws:SecureTransport": false}, false},
		{"bool missing", "Bool", "aws:SecureTransport", "false", map[string]any{}, false},
		{"null true absent", "Null", "aws:TokenIssueTime", "true", map[string]any{}, true},
		{"null true present", "Null", "aws:TokenIssueTime", "true", map[string]any{"aws:TokenIssueTime": "2020-01-01T00:00:00Z"}, false},
		{"null false present", "Null", "aws:TokenIssueTime", "false", map[string]any{"aws:TokenIssueTime": "2020-01-01T00:00:00Z"}, true},
		{"null false absent", "Null", "aws:TokenIssueTime", "false", map[string]any{}, false},

		// IfExists variants
		{"string equals if exists missing", "StringEqualsIfExists", "aws:username", "alice", map[string]any{}, true},
		{"string equals if exists present mismatch", "StringEqualsIfExists", "aws:username", "alice", map[string]any{"aws:username": "bob"}, false},
		{"string like if exists missing", "StringLikeIfExists", "s3:prefix", "home/*", map[string]any{}, true},
		{"bool if exists missing", "BoolIfExists", "aws:SecureTransport", "true", map[string]any{}, true},
		{"numeric if exists missing", "NumericLessThanIfExists", "s3:max-keys", 10, map[string]any{}, true},

		// Set qualifiers
		{"for all values all match", "ForAllValues:StringEquals", "aws:TagKeys", []string{"env", "team"}, map[string]any{"aws:TagKeys": []string{"env", "team"}}, true},
		{"for all values one unmatched", "ForAllValues:StringEquals", "aws:TagKeys", []string{"env"}, map[string]any{"aws:TagKeys": []string{"env", "team"}}, false},
		{"for all values missing key true", "ForAllValues:StringEquals", "aws:TagKeys", []string{"env"}, map[string]any{}, true},
		{"for all values string like", "ForAllValues:StringLike", "aws:TagKeys", []string{"team-*"}, map[string]any{"aws:TagKeys": []string{"team-a", "team-b"}}, true},
		{"for any value one matches", "ForAnyValue:StringEquals", "aws:TagKeys", []string{"env"}, map[string]any{"aws:TagKeys": []string{"env", "team"}}, true},
		{"for any value none match", "ForAnyValue:StringEquals", "aws:TagKeys", []string{"owner"}, map[string]any{"aws:TagKeys": []string{"env", "team"}}, false},
		{"for any value missing key false", "ForAnyValue:StringEquals", "aws:TagKeys", []string{"env"}, map[string]any{}, false},
		{"for any value if exists missing", "ForAnyValue:StringLikeIfExists", "aws:TagKeys", []string{"env"}, map[string]any{}, true},
		{"for any value not equals", "ForAnyValue:StringNotEquals", "aws:TagKeys", []string{"secret"}, map[string]any{"aws:TagKeys": []string{"secret", "public"}}, true},
		{"for all values not equals", "ForAllValues:StringNotEquals", "aws:TagKeys", []string{"secret"}, map[string]any{"aws:TagKeys": []string{"secret", "public"}}, false},
		{"for all values not equals all differ", "ForAllValues:StringNotEquals", "aws:TagKeys", []string{"secret"}, map[string]any{"aws:TagKeys": []string{"public", "team"}}, true},
		{"qualified numeric", "ForAllValues:NumericLessThan", "s3:counts", 10, map[string]any{"s3:counts": []any{1, 2, 9}}, true},

		// Negated operators with missing context keys evaluate true (except set/Null rules).
		{"string not equals missing key", "StringNotEquals", "aws:username", "alice", map[string]any{}, true},
		{"string not equals ignore case missing key", "StringNotEqualsIgnoreCase", "aws:username", "alice", map[string]any{}, true},
		{"string not like missing key", "StringNotLike", "s3:prefix", "home/*", map[string]any{}, true},
		{"numeric not equals missing key", "NumericNotEquals", "s3:max-keys", 10, map[string]any{}, true},
		{"arn not equals missing key", "ArnNotEquals", "aws:SourceArn", "arn:aws:s3:::bucket", map[string]any{}, true},
		{"arn not like missing key", "ArnNotLike", "aws:SourceArn", "arn:aws:s3:::bucket/*", map[string]any{}, true},
		{"positive string equals missing key", "StringEquals", "aws:username", "alice", map[string]any{}, false},
		{"for any value negated missing key false", "ForAnyValue:StringNotEquals", "aws:TagKeys", "secret", map[string]any{}, false},
		{"if exists suffix lowercase", "stringequalsifexists", "aws:username", "alice", map[string]any{}, true},
		{"if exists suffix mixed case present mismatch", "StringEqualsIFEXISTS", "aws:username", "alice", map[string]any{"aws:username": "bob"}, false},

		// ArnEquals/ArnNotEquals support per-component wildcards like ArnLike.
		{"arn equals wildcard resource", "ArnEquals", "aws:SourceArn", "arn:aws:s3:::bucket/*", map[string]any{"aws:SourceArn": "arn:aws:s3:::bucket/key"}, true},
		{"arn equals question wildcard", "ArnEquals", "aws:SourceArn", "arn:aws:iam::12345678901?:role/app", map[string]any{"aws:SourceArn": "arn:aws:iam::123456789012:role/app"}, true},
		{"arn equals wildcard mismatch", "ArnEquals", "aws:SourceArn", "arn:aws:s3:::bucket/*", map[string]any{"aws:SourceArn": "arn:aws:s3:::other/key"}, false},
		{"arn not equals wildcard mismatch", "ArnNotEquals", "aws:SourceArn", "arn:aws:s3:::bucket/*", map[string]any{"aws:SourceArn": "arn:aws:s3:::other/key"}, true},
		{"arn not equals wildcard match", "ArnNotEquals", "aws:SourceArn", "arn:aws:s3:::bucket/*", map[string]any{"aws:SourceArn": "arn:aws:s3:::bucket/key"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			decision := evaluateCondition(t, tc.operator, tc.key, tc.policyValues, tc.context)
			if decision.Allowed != tc.wantAllowed {
				t.Fatalf("Allowed=%v want %v (decision=%+v)", decision.Allowed, tc.wantAllowed, decision)
			}
			if !tc.wantAllowed && decision.EvalDecision != "implicitDeny" {
				t.Fatalf("expected implicitDeny, got %q", decision.EvalDecision)
			}
		})
	}
}

func TestConditionIPAddressAndNotIPAddress(t *testing.T) {
	cases := []struct {
		name string
		op   string
		key  string
		pv   any
		ctx  map[string]any
		want bool
	}{
		{"ip in cidr", "IpAddress", "aws:SourceIp", "10.0.0.0/8", map[string]any{"aws:SourceIp": "10.1.2.3"}, true},
		{"ip outside cidr", "IpAddress", "aws:SourceIp", "10.0.0.0/8", map[string]any{"aws:SourceIp": "203.0.113.5"}, false},
		{"ip exact", "IpAddress", "aws:SourceIp", "203.0.113.5", map[string]any{"aws:SourceIp": "203.0.113.5"}, true},
		{"notip outside cidr", "NotIpAddress", "aws:SourceIp", "10.0.0.0/8", map[string]any{"aws:SourceIp": "203.0.113.5"}, true},
		{"notip inside cidr", "NotIpAddress", "aws:SourceIp", "10.0.0.0/8", map[string]any{"aws:SourceIp": "10.1.2.3"}, false},
		{"ip invalid context", "IpAddress", "aws:SourceIp", "10.0.0.0/8", map[string]any{"aws:SourceIp": "not-an-ip"}, false},
		{"ip invalid policy", "IpAddress", "aws:SourceIp", "bad-cidr", map[string]any{"aws:SourceIp": "10.1.2.3"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := evaluateCondition(t, tc.op, tc.key, tc.pv, tc.ctx)
			if d.Allowed != tc.want {
				t.Fatalf("Allowed=%v want %v decision=%+v", d.Allowed, tc.want, d)
			}
		})
	}
}

func TestConditionUnsupportedOperatorFailsClosed(t *testing.T) {
	cases := []string{
		"DateBefore",
		"BinaryNotEquals",
		"BogusOperator",
		"StringEqualsExtra",
		"BadQualifier:StringEquals",
		"ForAllValues:",
		"ForAllValues:Null",
		"NullIfExists",
	}
	for _, op := range cases {
		t.Run(op, func(t *testing.T) {
			decision := evaluateCondition(t, op, "aws:username", "alice", map[string]any{"aws:username": "alice"})
			if decision.Allowed {
				t.Fatalf("unsupported operator %q must fail closed", op)
			}
			if decision.EvaluationError == "" {
				t.Fatalf("expected EvaluationError for %q", op)
			}
			if !strings.Contains(decision.Reason, "condition evaluation failed") {
				t.Fatalf("reason %q lacks clear condition failure", decision.Reason)
			}
		})
	}
}

func TestConditionMissingContextKeysRecorded(t *testing.T) {
	decision := evaluateCondition(t, "StringEquals", "aws:username", "alice", map[string]any{})
	if decision.Allowed {
		t.Fatal("expected deny when context key missing")
	}
	if len(decision.MissingContextKeys) != 1 || decision.MissingContextKeys[0] != "aws:username" {
		t.Fatalf("MissingContextKeys = %v", decision.MissingContextKeys)
	}
}

func TestConditionPolicyVariables(t *testing.T) {
	// Condition values and resource patterns both expand policy variables.
	ctx := MustMapContext(map[string]any{
		"aws:username":          "alice",
		"aws:PrincipalTag/team": "platform",
		"aws:TagKeys":           []string{"team-platform"},
	})
	doc := `{"Version":"2012-10-17","Statement":[{
		"Effect":"Allow",
		"Action":"s3:GetObject",
		"Resource":"arn:aws:s3:::home/${aws:username}/*",
		"Condition":{"StringEquals":{"aws:PrincipalTag/team":"${aws:PrincipalTag/team}"}}
	}]}`
	parsed, err := ParseDocument(doc)
	if err != nil {
		t.Fatal(err)
	}
	decision := (&Evaluator{}).Evaluate(EvaluationInput{
		Request: Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::home/alice/file", Context: ctx},
		Identity: IdentityPolicies{Identity: []Policy{{
			Identity: PolicyIdentity{Kind: PolicyKindInline, Name: "vars"},
			Document: parsed,
		}}},
	})
	if !decision.Allowed {
		t.Fatalf("expected allow with variables, got %+v", decision)
	}
	decision = (&Evaluator{}).Evaluate(EvaluationInput{
		Request: Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::home/bob/file", Context: ctx},
		Identity: IdentityPolicies{Identity: []Policy{{
			Identity: PolicyIdentity{Kind: PolicyKindInline, Name: "vars"},
			Document: parsed,
		}}},
	})
	if decision.Allowed {
		t.Fatalf("expected deny for other user resource")
	}
}

func TestPolicyVariableDefaultAndEscapes(t *testing.T) {
	ctx := MustMapContext(map[string]any{"aws:username": "alice"})
	in := "${aws:username} ${aws:PrincipalTag/missing, 'anonymous'} ${*} ${?} ${$} $${literal}"
	got := expandPolicyVariables(in, ctx, true)
	want := "alice anonymous * ? $ ${literal}"
	if got != want {
		t.Fatalf("expand = %q want %q", got, want)
	}
	if expandPolicyVariables(in, ctx, false) != in {
		t.Fatalf("variables must stay literal for 2008-10-17")
	}
	if got := expandPolicyVariables("${missing}", nil, true); got != "" {
		t.Fatalf("missing variable = %q", got)
	}
}

func TestDocument2008PolicyVariablesDisabled(t *testing.T) {
	ctx := MustMapContext(map[string]any{"aws:username": "alice"})
	doc := `{"Version":"2008-10-17","Statement":[{
		"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::home/${aws:username}/*"
	}]}`
	parsed, err := ParseDocument(doc)
	if err != nil {
		t.Fatal(err)
	}
	decision := (&Evaluator{}).Evaluate(EvaluationInput{
		Request: Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::home/alice/file", Context: ctx},
		Identity: IdentityPolicies{Identity: []Policy{{
			Identity: PolicyIdentity{Kind: PolicyKindInline, Name: "old"},
			Document: parsed,
		}}},
	})
	if decision.Allowed {
		t.Fatal("2008-10-17 document must not expand policy variables")
	}
}

func TestConditionMalformedNegatedOperandsFailClosed(t *testing.T) {
	cases := []struct {
		name         string
		operator     string
		key          string
		policyValues any
		context      map[string]any
		wantError    bool
	}{
		{"numeric not equals malformed policy value", "NumericNotEquals", "s3:max-keys", "not-a-number", map[string]any{"s3:max-keys": 10}, true},
		{"numeric greater than malformed policy value", "NumericGreaterThan", "s3:max-keys", "abc", map[string]any{"s3:max-keys": 10}, true},
		{"numeric not equals malformed context value", "NumericNotEquals", "s3:max-keys", 10, map[string]any{"s3:max-keys": "many"}, false},
		{"arn not equals malformed policy value", "ArnNotEquals", "aws:SourceArn", "not-an-arn", map[string]any{"aws:SourceArn": "arn:aws:s3:::bucket"}, true},
		{"arn not like malformed policy value", "ArnNotLike", "aws:SourceArn", "not-an-arn", map[string]any{"aws:SourceArn": "arn:aws:s3:::bucket"}, true},
		{"arn not equals malformed context value", "ArnNotEquals", "aws:SourceArn", "arn:aws:s3:::bucket", map[string]any{"aws:SourceArn": "not-an-arn"}, false},
		{"arn not like malformed context value", "ArnNotLike", "aws:SourceArn", "arn:aws:s3:::bucket/*", map[string]any{"aws:SourceArn": "not-an-arn"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			decision := evaluateCondition(t, tc.operator, tc.key, tc.policyValues, tc.context)
			if decision.Allowed {
				t.Fatalf("malformed operand must not grant: %+v", decision)
			}
			if tc.wantError {
				if decision.EvaluationError == "" {
					t.Fatalf("expected evaluation error, got %+v", decision)
				}
			} else if decision.Allowed {
				t.Fatalf("unexpected allow: %+v", decision)
			}
		})
	}
}

func TestNegatedMissingKeyDenyGuardrail(t *testing.T) {
	doc := `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"s3:*","Resource":"*"},
		{"Sid":"RequirePrincipalArn","Effect":"Deny","Action":"s3:*","Resource":"*",
		 "Condition":{"StringNotEquals":{"aws:PrincipalArn":"arn:aws:iam::123456789012:role/app"}}}
	]}`
	parsed, err := ParseDocument(doc)
	if err != nil {
		t.Fatal(err)
	}
	ev := &Evaluator{}
	identity := IdentityPolicies{Identity: []Policy{{
		Identity: PolicyIdentity{Kind: PolicyKindInline, Name: "guardrail"},
		Document: parsed,
	}}}

	// Missing key makes the negated condition true, so the Deny applies.
	missingCtx := MustMapContext(map[string]any{})
	decision := ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::bucket/key", Context: missingCtx},
		Identity: identity,
	})
	if decision.EvalDecision != "explicitDeny" {
		t.Fatalf("missing key guardrail must deny: %+v", decision)
	}

	allowedCtx := MustMapContext(map[string]any{"aws:PrincipalArn": "arn:aws:iam::123456789012:role/app"})
	decision = ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::bucket/key", Context: allowedCtx},
		Identity: identity,
	})
	if !decision.Allowed {
		t.Fatalf("matching guardrail principal must allow: %+v", decision)
	}
}
