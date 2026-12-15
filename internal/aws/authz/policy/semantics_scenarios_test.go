package policy

import "testing"

func TestEvaluatorPolicyVariablesAndBoundaries(t *testing.T) {
	ctx := MustMapContext(map[string]any{"aws:PrincipalAccount": "111111111111"})
	ev := &Evaluator{}

	variableDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::acct-${aws:PrincipalAccount}"}]}`
	legacyDoc := `{"Version":"2008-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::acct-${aws:PrincipalAccount}"}]}`
	wideIdentity := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*"}]}`

	tests := []struct {
		name      string
		identity  Policy
		boundary  *Policy
		resource  string
		wantAllow bool
		wantType  string
	}{
		{
			name:      "resource variable binds to caller account",
			identity:  inlinePolicy(t, "own-account", variableDoc),
			resource:  "arn:aws:s3:::acct-111111111111",
			wantAllow: true,
			wantType:  "allowed",
		},
		{
			name:      "resource variable does not match another account",
			identity:  inlinePolicy(t, "own-account", variableDoc),
			resource:  "arn:aws:s3:::acct-999988887777",
			wantAllow: false,
			wantType:  "implicitDeny",
		},
		{
			name:      "legacy document keeps variable literal",
			identity:  inlinePolicy(t, "legacy", legacyDoc),
			resource:  "arn:aws:s3:::acct-111111111111",
			wantAllow: false,
			wantType:  "implicitDeny",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			decision := ev.Evaluate(EvaluationInput{
				Request:  Request{Action: "s3:ListBucket", Resource: tc.resource, Context: ctx},
				Identity: IdentityPolicies{Identity: []Policy{tc.identity}},
			})
			if decision.Allowed != tc.wantAllow || decision.EvalDecision != tc.wantType {
				t.Fatalf("decision = %+v, want allowed=%v type=%s", decision, tc.wantAllow, tc.wantType)
			}
		})
	}

	boundary := mustPolicy(t, PolicyIdentity{Kind: PolicyKindPermissionsBoundary, ARN: "arn:aws:iam::111111111111:policy/own-account"}, variableDoc)
	legacyBoundary := mustPolicy(t, PolicyIdentity{Kind: PolicyKindPermissionsBoundary, ARN: "arn:aws:iam::111111111111:policy/legacy"}, legacyDoc)
	identity := inlinePolicy(t, "wide", wideIdentity)
	for _, tc := range []struct {
		name      string
		boundary  Policy
		resource  string
		wantAllow bool
	}{
		{"boundary variable allows own account bucket", boundary, "arn:aws:s3:::acct-111111111111", true},
		{"boundary variable denies other account bucket", boundary, "arn:aws:s3:::acct-222222222222", false},
		{"legacy boundary keeps variable literal", legacyBoundary, "arn:aws:s3:::acct-111111111111", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decision := ev.Evaluate(EvaluationInput{
				Request:  Request{Action: "s3:ListBucket", Resource: tc.resource, Context: ctx},
				Identity: IdentityPolicies{Identity: []Policy{identity}, PermissionsBoundary: []Policy{tc.boundary}},
			})
			if decision.Allowed != tc.wantAllow {
				t.Fatalf("decision = %+v, want allowed=%v", decision, tc.wantAllow)
			}
			if !tc.wantAllow && decision.EvalDecision != "implicitDeny" {
				t.Fatalf("boundary refusal decision = %+v", decision)
			}
		})
	}
}

func TestEvaluatorConditionSemantics(t *testing.T) {
	tests := []struct {
		name      string
		operator  string
		key       string
		values    any
		context   map[string]any
		wantAllow bool
	}{
		{
			name: "string like preserves case", operator: "StringLike", key: "s3:prefix",
			values: "home/Alice/*", context: map[string]any{"s3:prefix": "home/Alice/notes"}, wantAllow: true,
		},
		{
			name: "string like case mismatch fails", operator: "StringLike", key: "s3:prefix",
			values: "home/Alice/*", context: map[string]any{"s3:prefix": "home/alice/notes"}, wantAllow: false,
		},
		{
			name: "string equals ignore case matches", operator: "StringEqualsIgnoreCase", key: "aws:username",
			values: "Alice", context: map[string]any{"aws:username": "alice"}, wantAllow: true,
		},
		{
			name: "for all values is case sensitive", operator: "ForAllValues:StringLike", key: "aws:TagKeys",
			values: []string{"home/Alice/*"}, context: map[string]any{"aws:TagKeys": []string{"home/Alice/notes", "home/alice/notes"}}, wantAllow: false,
		},
		{
			name: "for any value accepts one matching spelling", operator: "ForAnyValue:StringLike", key: "aws:TagKeys",
			values: []string{"home/Alice/*"}, context: map[string]any{"aws:TagKeys": []string{"home/Alice/notes", "home/alice/notes"}}, wantAllow: true,
		},
		{
			name: "arn equals is case sensitive", operator: "ArnEquals", key: "aws:SourceArn",
			values: "arn:aws:sns:us-east-1:111122223333:Alerts", context: map[string]any{"aws:SourceArn": "arn:aws:sns:us-east-1:111122223333:alerts"}, wantAllow: false,
		},
		{
			name: "arn like matches component wildcards", operator: "ArnLike", key: "aws:SourceArn",
			values: "arn:aws:lambda:us-east-1:*:function:worker:*", context: map[string]any{"aws:SourceArn": "arn:aws:lambda:us-east-1:111122223333:function:worker:live"}, wantAllow: true,
		},
		{
			name: "arn like does not cross arn components", operator: "ArnLike", key: "aws:SourceArn",
			values: "arn:aws:lambda:us-east-1:*:worker", context: map[string]any{"aws:SourceArn": "arn:aws:lambda:us-east-1:111122223333:function:worker"}, wantAllow: false,
		},
		{
			name: "arn not like requires mismatch against every policy value", operator: "ArnNotLike", key: "aws:SourceArn",
			values: []string{"arn:aws:sns:*:*:Alerts", "arn:aws:sns:*:*:alerts"}, context: map[string]any{"aws:SourceArn": "arn:aws:sns:us-east-1:111122223333:alerts"}, wantAllow: false,
		},
		{
			name: "arn not like allows unmatched values", operator: "ArnNotLike", key: "aws:SourceArn",
			values: []string{"arn:aws:sns:*:*:Alerts", "arn:aws:sns:*:*:Warnings"}, context: map[string]any{"aws:SourceArn": "arn:aws:sns:us-east-1:111122223333:alerts"}, wantAllow: true,
		},
		{
			name: "numeric comparison is exact beyond float precision", operator: "NumericGreaterThan", key: "s3:max-keys",
			values: "9007199254740992", context: map[string]any{"s3:max-keys": "9007199254740993"}, wantAllow: true,
		},
		{
			name: "numeric less than compares exactly", operator: "NumericLessThan", key: "s3:max-keys",
			values: "9007199254740992", context: map[string]any{"s3:max-keys": "9007199254740993"}, wantAllow: false,
		},
		{
			name: "ipv6 cidr matches address family", operator: "IpAddress", key: "aws:SourceIp",
			values: "2001:db8::/32", context: map[string]any{"aws:SourceIp": "2001:db8::42"}, wantAllow: true,
		},
		{
			name: "ipv4 cidr does not match ipv6", operator: "IpAddress", key: "aws:SourceIp",
			values: "0.0.0.0/0", context: map[string]any{"aws:SourceIp": "2001:db8::42"}, wantAllow: false,
		},
		{
			name: "not ip address rejects invalid context value", operator: "NotIpAddress", key: "aws:SourceIp",
			values: "203.0.113.0/24", context: map[string]any{"aws:SourceIp": "invalid"}, wantAllow: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			decision := evaluateCondition(t, tc.operator, tc.key, tc.values, tc.context)
			if decision.Allowed != tc.wantAllow {
				t.Fatalf("Allowed=%v want %v (decision=%+v)", decision.Allowed, tc.wantAllow, decision)
			}
			if !tc.wantAllow && decision.EvalDecision != "implicitDeny" {
				t.Fatalf("denied result decision = %q", decision.EvalDecision)
			}
		})
	}
}

func TestEvaluatorResourcePolicyPrincipalTypesAndCrossAccount(t *testing.T) {
	ev := &Evaluator{}
	principal := PrincipalContext{
		AccountID: "222222222222",
		ARN:       "arn:aws:iam::222222222222:user/reader",
		Type:      PrincipalTypeUser,
	}
	identity := inlinePolicy(t, "reader", identityDoc(`"s3:GetObject"`, `"arn:aws:s3:::shared/*"`))
	request := Request{
		Action:               "s3:GetObject",
		Resource:             "arn:aws:s3:::shared/doc",
		Principal:            principal,
		ResourceOwnerAccount: "111111111111",
	}

	serviceWildcard := mustPolicy(t, PolicyIdentity{Kind: PolicyKindResource, Name: "service-wildcard"},
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"*"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::shared/*"}]}`)
	decision := ev.Evaluate(EvaluationInput{
		Request:          request,
		Identity:         IdentityPolicies{Identity: []Policy{identity}},
		ResourcePolicies: []Policy{serviceWildcard},
	})
	if decision.Allowed || decision.EvalDecision != "implicitDeny" {
		t.Fatalf("service wildcard granted IAM caller: %+v", decision)
	}

	accountGrant := mustPolicy(t, PolicyIdentity{Kind: PolicyKindResource, Name: "account-grant"},
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::shared/*"}]}`)
	decision = ev.Evaluate(EvaluationInput{
		Request:          request,
		Identity:         IdentityPolicies{Identity: []Policy{identity}},
		ResourcePolicies: []Policy{accountGrant},
	})
	if !decision.Allowed {
		t.Fatalf("cross-account identity plus resource allow denied: %+v", decision)
	}

	decision = ev.Evaluate(EvaluationInput{
		Request:          request,
		ResourcePolicies: []Policy{accountGrant},
	})
	if decision.Allowed {
		t.Fatalf("cross-account resource allow without identity allow accepted: %+v", decision)
	}

	sessionDeny := mustPolicy(t, PolicyIdentity{Kind: PolicyKindSession, Name: "deny-delete"},
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::shared/*"}]}`)
	decision = ev.Evaluate(EvaluationInput{
		Request: Request{
			Action:   "s3:DeleteObject",
			Resource: "arn:aws:s3:::shared/doc",
		},
		Identity: IdentityPolicies{
			Identity: []Policy{inlinePolicy(t, "all", identityDoc(`"s3:*"`, `"*"`))},
			Session:  []Policy{sessionDeny},
		},
	})
	if decision.Allowed || decision.EvalDecision != "explicitDeny" || decision.DecidingPolicy == nil ||
		decision.DecidingPolicy.Kind != PolicyKindSession {
		t.Fatalf("session explicit deny decision = %+v", decision)
	}
}
