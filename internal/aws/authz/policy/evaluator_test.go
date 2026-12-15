package policy

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func mustPolicy(t *testing.T, identity PolicyIdentity, doc string) Policy {
	t.Helper()
	p, err := ParsePolicy(doc, identity)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	return p
}

func inlinePolicy(t *testing.T, name, doc string) Policy {
	t.Helper()
	return mustPolicy(t, PolicyIdentity{Kind: PolicyKindInline, Name: name}, doc)
}

func identityDoc(action, resource string) string {
	return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":` + action + `,"Resource":` + resource + `}]}`
}

func TestEvaluatorBasicMatching(t *testing.T) {
	tests := []struct {
		name       string
		policyDocs []string
		action     string
		resource   string
		want       string
	}{
		{
			name:       "exact allow",
			policyDocs: []string{identityDoc(`"s3:GetObject"`, `"arn:aws:s3:::bucket/key"`)},
			action:     "s3:GetObject",
			resource:   "arn:aws:s3:::bucket/key",
			want:       "allowed",
		},
		{
			name:       "action case insensitive",
			policyDocs: []string{identityDoc(`"S3:GETOBJECT"`, `"*"`)},
			action:     "s3:GetObject",
			resource:   "arn:aws:s3:::bucket/key",
			want:       "allowed",
		},
		{
			name:       "resource case sensitive",
			policyDocs: []string{identityDoc(`"s3:GetObject"`, `"arn:aws:s3:::Bucket/*"`)},
			action:     "s3:GetObject",
			resource:   "arn:aws:s3:::bucket/key",
			want:       "implicitDeny",
		},
		{
			name:       "action wildcard",
			policyDocs: []string{identityDoc(`"s3:Get*"`, `"arn:aws:s3:::bucket/*"`)},
			action:     "s3:GetObject",
			resource:   "arn:aws:s3:::bucket/key",
			want:       "allowed",
		},
		{
			name:       "resource wildcard",
			policyDocs: []string{identityDoc(`"s3:*"`, `"arn:aws:s3:::bucket/*"`)},
			action:     "s3:PutObject",
			resource:   "arn:aws:s3:::bucket/dir/file",
			want:       "allowed",
		},
		{
			name:       "resource mismatch",
			policyDocs: []string{identityDoc(`"s3:*"`, `"arn:aws:s3:::bucket/*"`)},
			action:     "s3:GetObject",
			resource:   "arn:aws:s3:::other/key",
			want:       "implicitDeny",
		},
		{
			name:       "no policy implicit deny",
			policyDocs: nil,
			action:     "s3:GetObject",
			resource:   "arn:aws:s3:::bucket/key",
			want:       "implicitDeny",
		},
		{
			name:       "notaction allow unlisted",
			policyDocs: []string{`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","NotAction":"iam:*","Resource":"*"}]}`},
			action:     "s3:GetObject",
			resource:   "*",
			want:       "allowed",
		},
		{
			name:       "notaction allow blocked for listed",
			policyDocs: []string{`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","NotAction":"iam:*","Resource":"*"}]}`},
			action:     "iam:CreateUser",
			resource:   "*",
			want:       "implicitDeny",
		},
		{
			name:       "notresource allow other resource",
			policyDocs: []string{`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","NotResource":"arn:aws:s3:::secret/*"}]}`},
			action:     "s3:GetObject",
			resource:   "arn:aws:s3:::public/key",
			want:       "allowed",
		},
		{
			name:       "notresource allow excluded",
			policyDocs: []string{`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","NotResource":"arn:aws:s3:::secret/*"}]}`},
			action:     "s3:GetObject",
			resource:   "arn:aws:s3:::secret/key",
			want:       "implicitDeny",
		},
		{
			name: "explicit deny wins over allow",
			policyDocs: []string{
				identityDoc(`"s3:*"`, `"*"`),
				`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::bucket/protected/*"}]}`,
			},
			action:   "s3:DeleteObject",
			resource: "arn:aws:s3:::bucket/protected/file",
			want:     "explicitDeny",
		},
		{
			name: "explicit deny not applicable",
			policyDocs: []string{
				identityDoc(`"s3:*"`, `"*"`),
				`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::bucket/protected/*"}]}`,
			},
			action:   "s3:GetObject",
			resource: "arn:aws:s3:::bucket/protected/file",
			want:     "allowed",
		},
		{
			name:       "notaction deny catches others",
			policyDocs: []string{`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","NotAction":"s3:ListBucket","Resource":"*"}]}`},
			action:     "s3:GetObject",
			resource:   "*",
			want:       "explicitDeny",
		},
		{
			name:       "notresource deny catches listed",
			policyDocs: []string{`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:*","NotResource":"arn:aws:s3:::allowed/*"}]}`},
			action:     "s3:GetObject",
			resource:   "arn:aws:s3:::other/key",
			want:       "explicitDeny",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var policies []Policy
			for i, doc := range tc.policyDocs {
				policies = append(policies, inlinePolicy(t, "p"+string(rune('0'+i)), doc))
			}
			decision := (&Evaluator{}).Evaluate(EvaluationInput{
				Request:  Request{Action: tc.action, Resource: tc.resource},
				Identity: IdentityPolicies{Identity: policies},
			})
			if decision.EvalDecision != tc.want {
				t.Fatalf("EvalDecision = %q want %q (decision=%+v)", decision.EvalDecision, tc.want, decision)
			}
			if decision.Allowed != (tc.want == "allowed") {
				t.Fatalf("Allowed = %v", decision.Allowed)
			}
		})
	}
}

func TestEvaluatorDecisionRecordExplainsPolicy(t *testing.T) {
	allow := inlinePolicy(t, "allow-s3", `{"Version":"2012-10-17","Statement":[{"Sid":"AllowRead","Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`)
	deny := inlinePolicy(t, "deny-delete", `{"Version":"2012-10-17","Statement":[{"Sid":"DenySecret","Effect":"Deny","Action":"s3:*","Resource":"arn:aws:s3:::secret/*"}]}`)
	ev := &Evaluator{}

	allowed := ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::public/file"},
		Identity: IdentityPolicies{Identity: []Policy{allow}},
	})
	if !allowed.Allowed {
		t.Fatalf("expected allow, got %+v", allowed)
	}
	if allowed.DecidingPolicy == nil || allowed.DecidingPolicy.Name != "allow-s3" {
		t.Fatalf("DecidingPolicy = %+v", allowed.DecidingPolicy)
	}
	if len(allowed.MatchedStatements) != 1 || allowed.MatchedStatements[0].Sid != "AllowRead" {
		t.Fatalf("MatchedStatements = %+v", allowed.MatchedStatements)
	}
	if !strings.Contains(allowed.Explain(), "allow-s3") {
		t.Fatalf("Explain = %q", allowed.Explain())
	}

	denied := ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:DeleteObject", Resource: "arn:aws:s3:::secret/file"},
		Identity: IdentityPolicies{Identity: []Policy{allow, deny}},
	})
	if denied.EvalDecision != "explicitDeny" {
		t.Fatalf("expected explicitDeny, got %+v", denied)
	}
	if denied.DecidingPolicy == nil || denied.DecidingPolicy.Name != "deny-delete" {
		t.Fatalf("DecidingPolicy = %+v", denied.DecidingPolicy)
	}
	if denied.DecidingStatement == nil || denied.DecidingStatement.Sid != "DenySecret" {
		t.Fatalf("DecidingStatement = %+v", denied.DecidingStatement)
	}
	if !strings.Contains(denied.Reason, "deny-delete") || !strings.Contains(denied.Reason, "DenySecret") {
		t.Fatalf("Reason = %q", denied.Reason)
	}
}

func TestEvaluatorPermissionsBoundary(t *testing.T) {
	identity := inlinePolicy(t, "identity", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`)
	boundary := mustPolicy(t, PolicyIdentity{Kind: PolicyKindPermissionsBoundary, ARN: "arn:aws:iam::123:policy/boundary", Name: "boundary"},
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`)
	ev := &Evaluator{}

	allowed := ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k"},
		Identity: IdentityPolicies{Identity: []Policy{identity}, PermissionsBoundary: []Policy{boundary}},
	})
	if !allowed.Allowed {
		t.Fatalf("boundary allow expected allowed: %+v", allowed)
	}

	denied := ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:PutObject", Resource: "arn:aws:s3:::b/k"},
		Identity: IdentityPolicies{Identity: []Policy{identity}, PermissionsBoundary: []Policy{boundary}},
	})
	if denied.Allowed || denied.EvalDecision != "implicitDeny" {
		t.Fatalf("boundary implicit deny expected: %+v", denied)
	}
	if !strings.Contains(denied.Reason, "permissions boundary") {
		t.Fatalf("reason = %q", denied.Reason)
	}
	if denied.DecidingPolicy != nil {
		t.Fatalf("expected no deciding policy on implicit boundary deny: %+v", denied.DecidingPolicy)
	}

	denyBoundary := mustPolicy(t, PolicyIdentity{Kind: PolicyKindPermissionsBoundary, ARN: "arn:aws:iam::123:policy/deny"},
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:GetObject","Resource":"*"}]}`)
	explicit := ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k"},
		Identity: IdentityPolicies{Identity: []Policy{identity}, PermissionsBoundary: []Policy{denyBoundary}},
	})
	if explicit.EvalDecision != "explicitDeny" {
		t.Fatalf("boundary explicit deny expected: %+v", explicit)
	}

	// A boundary allow cannot grant by itself.
	noIdentity := ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k"},
		Identity: IdentityPolicies{PermissionsBoundary: []Policy{boundary}},
	})
	if noIdentity.Allowed {
		t.Fatalf("boundary alone must not grant: %+v", noIdentity)
	}
}

func TestEvaluatorSessionPolicy(t *testing.T) {
	identity := inlinePolicy(t, "identity", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`)
	session := mustPolicy(t, PolicyIdentity{Kind: PolicyKindSession, Name: "session"},
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`)
	ev := &Evaluator{}

	allowed := ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k"},
		Identity: IdentityPolicies{Identity: []Policy{identity}, Session: []Policy{session}},
	})
	if !allowed.Allowed {
		t.Fatalf("session allow expected allowed: %+v", allowed)
	}

	denied := ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:PutObject", Resource: "arn:aws:s3:::b/k"},
		Identity: IdentityPolicies{Identity: []Policy{identity}, Session: []Policy{session}},
	})
	if denied.Allowed || !strings.Contains(denied.Reason, "session policy") {
		t.Fatalf("expected session policy implicit deny: %+v", denied)
	}

	sessionDeny := mustPolicy(t, PolicyIdentity{Kind: PolicyKindSession, Name: "session-deny"},
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:GetObject","Resource":"*"}]}`)
	explicit := ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k"},
		Identity: IdentityPolicies{Identity: []Policy{identity}, Session: []Policy{sessionDeny}},
	})
	if explicit.EvalDecision != "explicitDeny" {
		t.Fatalf("expected session explicit deny: %+v", explicit)
	}
}

func TestEvaluatorResourcePolicyAndCrossAccount(t *testing.T) {
	identity := inlinePolicy(t, "identity", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}`)
	resourceAllow := mustPolicy(t, PolicyIdentity{Kind: PolicyKindResource, Name: "bucket-policy"},
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"111111111111"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}`)
	resourceDeny := mustPolicy(t, PolicyIdentity{Kind: PolicyKindResource, Name: "bucket-deny"},
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::bucket/*"}]}`)
	principal := PrincipalContext{AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/alice", Type: PrincipalTypeUser}
	ev := &Evaluator{}

	t.Run("same account direct principal allow grants without identity allow", func(t *testing.T) {
		directAllow := mustPolicy(t, PolicyIdentity{Kind: PolicyKindResource, Name: "bucket-policy"},
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::111111111111:user/alice"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}`)
		decision := ev.Evaluate(EvaluationInput{
			Request: Request{
				Action: "s3:GetObject", Resource: "arn:aws:s3:::bucket/key",
				Principal: principal, ResourceOwnerAccount: "111111111111",
			},
			ResourcePolicies: []Policy{directAllow},
		})
		if !decision.Allowed {
			t.Fatalf("expected resource allow: %+v", decision)
		}
	})

	t.Run("same account account principal delegates and requires identity allow", func(t *testing.T) {
		decision := ev.Evaluate(EvaluationInput{
			Request: Request{
				Action: "s3:GetObject", Resource: "arn:aws:s3:::bucket/key",
				Principal: principal, ResourceOwnerAccount: "111111111111",
			},
			ResourcePolicies: []Policy{resourceAllow},
		})
		if decision.Allowed || decision.EvalDecision != "implicitDeny" || !strings.Contains(decision.Reason, "delegates to the account") {
			t.Fatalf("expected account delegation denial: %+v", decision)
		}
		decision = ev.Evaluate(EvaluationInput{
			Request: Request{
				Action: "s3:GetObject", Resource: "arn:aws:s3:::bucket/key",
				Principal: principal, ResourceOwnerAccount: "111111111111",
			},
			Identity:         IdentityPolicies{Identity: []Policy{identity}},
			ResourcePolicies: []Policy{resourceAllow},
		})
		if !decision.Allowed {
			t.Fatalf("expected delegation with identity allow: %+v", decision)
		}
	})

	t.Run("resource deny wins", func(t *testing.T) {
		decision := ev.Evaluate(EvaluationInput{
			Request: Request{
				Action: "s3:DeleteObject", Resource: "arn:aws:s3:::bucket/key",
				Principal: principal, ResourceOwnerAccount: "111111111111",
			},
			Identity:         IdentityPolicies{Identity: []Policy{identity}},
			ResourcePolicies: []Policy{resourceDeny},
		})
		if decision.EvalDecision != "explicitDeny" {
			t.Fatalf("expected explicit deny: %+v", decision)
		}
	})

	t.Run("principal mismatch does not grant", func(t *testing.T) {
		other := PrincipalContext{AccountID: "222222222222", ARN: "arn:aws:iam::222222222222:user/bob", Type: PrincipalTypeUser}
		decision := ev.Evaluate(EvaluationInput{
			Request: Request{
				Action: "s3:GetObject", Resource: "arn:aws:s3:::bucket/key",
				Principal: other, ResourceOwnerAccount: "111111111111",
			},
			ResourcePolicies: []Policy{resourceAllow},
		})
		if decision.Allowed {
			t.Fatalf("expected deny for unmatched principal: %+v", decision)
		}
	})

	t.Run("cross account requires identity allow", func(t *testing.T) {
		crossIdentity := inlinePolicy(t, "identity-222", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`)
		decision := ev.Evaluate(EvaluationInput{
			Request: Request{
				Action: "s3:GetObject", Resource: "arn:aws:s3:::bucket/key",
				Principal: principal, ResourceOwnerAccount: "222222222222",
			},
			ResourcePolicies: []Policy{resourceAllow},
		})
		if decision.Allowed {
			t.Fatalf("cross account without identity must deny: %+v", decision)
		}
		if !strings.Contains(decision.Reason, "identity-based") {
			t.Fatalf("reason = %q", decision.Reason)
		}

		decision = ev.Evaluate(EvaluationInput{
			Request: Request{
				Action: "s3:GetObject", Resource: "arn:aws:s3:::bucket/key",
				Principal: principal, ResourceOwnerAccount: "222222222222",
			},
			Identity:         IdentityPolicies{Identity: []Policy{crossIdentity}},
			ResourcePolicies: []Policy{resourceAllow},
		})
		if !decision.Allowed {
			t.Fatalf("cross account with both allows must allow: %+v", decision)
		}
	})

	t.Run("cross account requires resource allow", func(t *testing.T) {
		decision := ev.Evaluate(EvaluationInput{
			Request: Request{
				Action: "s3:GetObject", Resource: "arn:aws:s3:::bucket/key",
				Principal: principal, ResourceOwnerAccount: "222222222222",
			},
			Identity: IdentityPolicies{Identity: []Policy{identity}},
		})
		if decision.Allowed {
			t.Fatalf("cross account without resource policy must deny: %+v", decision)
		}
		if !strings.Contains(decision.Reason, "resource-based") {
			t.Fatalf("reason = %q", decision.Reason)
		}
	})

	t.Run("resource policy without principal does not apply", func(t *testing.T) {
		noPrincipal := mustPolicy(t, PolicyIdentity{Kind: PolicyKindResource, Name: "malformed-resource"},
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`)
		decision := ev.Evaluate(EvaluationInput{
			Request: Request{
				Action: "s3:GetObject", Resource: "arn:aws:s3:::bucket/key",
				Principal: principal, ResourceOwnerAccount: "111111111111",
			},
			ResourcePolicies: []Policy{noPrincipal},
		})
		if decision.Allowed {
			t.Fatalf("resource statement without Principal must not apply: %+v", decision)
		}
	})
}

type resourcePolicyProviderFunc func(context.Context, Request) ([]Policy, error)

func (f resourcePolicyProviderFunc) PoliciesFor(ctx context.Context, req Request) ([]Policy, error) {
	return f(ctx, req)
}

func TestEvaluatorResourcePolicyProviderHook(t *testing.T) {
	resourceAllow := mustPolicy(t, PolicyIdentity{Kind: PolicyKindResource, Name: "hook-policy"},
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"*"}]}`)
	principal := PrincipalContext{AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/alice", Type: PrincipalTypeUser}
	called := false
	ev := &Evaluator{
		ResourcePolicyProvider: resourcePolicyProviderFunc(func(_ context.Context, req Request) ([]Policy, error) {
			called = true
			if req.Action != "s3:GetObject" {
				t.Fatalf("unexpected action %q", req.Action)
			}
			return []Policy{resourceAllow}, nil
		}),
	}
	decision := ev.Evaluate(EvaluationInput{
		Request: Request{
			Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k",
			Principal: principal, ResourceOwnerAccount: "111111111111",
		},
	})
	if !called {
		t.Fatal("resource policy provider not called")
	}
	if !decision.Allowed {
		t.Fatalf("expected allow from provider hook: %+v", decision)
	}

	failing := &Evaluator{
		ResourcePolicyProvider: resourcePolicyProviderFunc(func(context.Context, Request) ([]Policy, error) {
			return nil, errors.New("lookup failed")
		}),
	}
	decision = failing.Evaluate(EvaluationInput{
		Request: Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k", Principal: principal},
	})
	if decision.Allowed || !strings.Contains(decision.Reason, "lookup failed") {
		t.Fatalf("provider error must fail closed: %+v", decision)
	}
}

type scpProviderFunc func(context.Context, Request) (SCPDecision, error)

func (f scpProviderFunc) EvaluateSCP(ctx context.Context, req Request) (SCPDecision, error) {
	return f(ctx, req)
}

func TestEvaluatorSCPHook(t *testing.T) {
	identity := inlinePolicy(t, "identity", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`)
	req := Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k"}
	base := EvaluationInput{Request: req, Identity: IdentityPolicies{Identity: []Policy{identity}}}

	t.Run("no-op default", func(t *testing.T) {
		decision := (&Evaluator{SCP: NoOpSCP{}}).Evaluate(base)
		if !decision.Allowed {
			t.Fatalf("expected allow without SCP restrictions: %+v", decision)
		}
	})

	t.Run("explicit deny", func(t *testing.T) {
		deny := StatementMatch{PolicyIdentity: PolicyIdentity{Kind: PolicyKindSCP, ARN: "arn:aws:organizations::1:policy/deny"}, Effect: EffectDeny}
		ev := &Evaluator{SCP: scpProviderFunc(func(context.Context, Request) (SCPDecision, error) {
			return SCPDecision{Evaluated: true, ExplicitDeny: &deny}, nil
		})}
		decision := ev.Evaluate(base)
		if decision.EvalDecision != "explicitDeny" {
			t.Fatalf("expected explicit deny: %+v", decision)
		}
	})

	t.Run("not allowed", func(t *testing.T) {
		allowed := false
		ev := &Evaluator{SCP: scpProviderFunc(func(context.Context, Request) (SCPDecision, error) {
			return SCPDecision{Evaluated: true, Allowed: &allowed, Reason: "SCP missing allow"}, nil
		})}
		decision := ev.Evaluate(base)
		if decision.Allowed || !strings.Contains(decision.Reason, "SCP missing allow") {
			t.Fatalf("expected SCP implicit deny: %+v", decision)
		}
	})

	t.Run("hook error fails closed", func(t *testing.T) {
		ev := &Evaluator{SCP: scpProviderFunc(func(context.Context, Request) (SCPDecision, error) {
			return SCPDecision{}, errors.New("boom")
		})}
		decision := ev.Evaluate(base)
		if decision.Allowed || !strings.Contains(decision.Reason, "boom") {
			t.Fatalf("expected fail closed on hook error: %+v", decision)
		}
	})
}

func TestEvaluatorMalformedAndConditionErrorsFailClosed(t *testing.T) {
	ev := &Evaluator{}
	decision := ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:GetObject", Resource: "*"},
		Identity: IdentityPolicies{ParseErrors: []string{"role/app:bad: invalid JSON"}},
	})
	if decision.Allowed || !strings.Contains(decision.Reason, "malformed policy") {
		t.Fatalf("expected fail closed on parse errors: %+v", decision)
	}

	allowBadCond := inlinePolicy(t, "bad-allow",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*","Condition":{"BogusOperator":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}}]}`)
	decision = ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:GetObject", Resource: "*"},
		Identity: IdentityPolicies{Identity: []Policy{allowBadCond}},
	})
	if decision.Allowed || decision.EvaluationError == "" {
		t.Fatalf("unsupported operator in allow must deny with error: %+v", decision)
	}

	denyBadCond := inlinePolicy(t, "bad-deny",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:GetObject","Resource":"*","Condition":{"BogusOperator":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}}]}`)
	decision = ev.Evaluate(EvaluationInput{
		Request:  Request{Action: "s3:GetObject", Resource: "*"},
		Identity: IdentityPolicies{Identity: []Policy{denyBadCond}},
	})
	if decision.Allowed || decision.EvalDecision != "explicitDeny" || decision.EvaluationError == "" {
		t.Fatalf("unsupported operator in deny must fail closed: %+v", decision)
	}
}

func TestEvaluatorMissingActionOrResource(t *testing.T) {
	ev := &Evaluator{}
	if decision := ev.Evaluate(EvaluationInput{Request: Request{Action: "", Resource: "*"}}); decision.Allowed {
		t.Fatalf("empty action must deny")
	}
	if decision := ev.Evaluate(EvaluationInput{Request: Request{Action: "s3:*", Resource: ""}}); decision.Allowed {
		t.Fatalf("empty resource must deny")
	}
}

func TestEvaluatorSameAccountResourceGrantBoundarySessionRules(t *testing.T) {
	resourcePolicy := func(principalJSON string) Policy {
		return mustPolicy(t, PolicyIdentity{Kind: PolicyKindResource, Name: "bucket-policy"},
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":`+principalJSON+`,"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}`)
	}
	boundaryImplicitDeny := mustPolicy(t, PolicyIdentity{Kind: PolicyKindPermissionsBoundary, ARN: "arn:aws:iam::111:policy/boundary"},
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"ec2:DescribeInstances","Resource":"*"}]}`)
	sessionImplicitDeny := mustPolicy(t, PolicyIdentity{Kind: PolicyKindSession, Name: "session"},
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"ec2:DescribeInstances","Resource":"*"}]}`)
	ev := &Evaluator{}

	user := PrincipalContext{AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/alice", Type: PrincipalTypeUser}
	assumed := PrincipalContext{AccountID: "111111111111", ARN: "arn:aws:sts::111111111111:assumed-role/app/session", Type: PrincipalTypeAssumedRole}
	federated := PrincipalContext{AccountID: "111111111111", ARN: "arn:aws:sts::111111111111:federated-user/bob", Type: PrincipalTypeFederated}

	tests := []struct {
		name          string
		principal     PrincipalContext
		policy        Policy
		boundaries    []Policy
		sessions      []Policy
		resourceOwner string
		wantAllowed   bool
		wantDecision  string
	}{
		{
			name:          "direct IAM user ARN exempt from boundary and session implicit deny",
			principal:     user,
			policy:        resourcePolicy(`{"AWS":"arn:aws:iam::111111111111:user/alice"}`),
			boundaries:    []Policy{boundaryImplicitDeny},
			sessions:      []Policy{sessionImplicitDeny},
			resourceOwner: "111111111111",
			wantAllowed:   true,
			wantDecision:  "allowed",
		},
		{
			name:          "direct role session ARN exempt",
			principal:     assumed,
			policy:        resourcePolicy(`{"AWS":"arn:aws:sts::111111111111:assumed-role/app/session"}`),
			boundaries:    []Policy{boundaryImplicitDeny},
			sessions:      []Policy{sessionImplicitDeny},
			resourceOwner: "111111111111",
			wantAllowed:   true,
			wantDecision:  "allowed",
		},
		{
			name:          "direct federated session ARN exempt",
			principal:     federated,
			policy:        resourcePolicy(`{"AWS":"arn:aws:sts::111111111111:federated-user/bob"}`),
			boundaries:    []Policy{boundaryImplicitDeny},
			sessions:      []Policy{sessionImplicitDeny},
			resourceOwner: "111111111111",
			wantAllowed:   true,
			wantDecision:  "allowed",
		},
		{
			name:          "wildcard principal exempt",
			principal:     assumed,
			policy:        resourcePolicy(`"*"`),
			boundaries:    []Policy{boundaryImplicitDeny},
			sessions:      []Policy{sessionImplicitDeny},
			resourceOwner: "111111111111",
			wantAllowed:   true,
			wantDecision:  "allowed",
		},
		{
			name:          "role ARN grant remains limited by boundary",
			principal:     assumed,
			policy:        resourcePolicy(`{"AWS":"arn:aws:iam::111111111111:role/app"}`),
			boundaries:    []Policy{boundaryImplicitDeny},
			resourceOwner: "111111111111",
			wantAllowed:   false,
			wantDecision:  "implicitDeny",
		},
		{
			name:          "role ARN grant remains limited by session",
			principal:     assumed,
			policy:        resourcePolicy(`{"AWS":"arn:aws:iam::111111111111:role/app"}`),
			sessions:      []Policy{sessionImplicitDeny},
			resourceOwner: "111111111111",
			wantAllowed:   false,
			wantDecision:  "implicitDeny",
		},
		{
			name:          "account principal grant remains limited",
			principal:     user,
			policy:        resourcePolicy(`{"AWS":"111111111111"}`),
			boundaries:    []Policy{boundaryImplicitDeny},
			resourceOwner: "111111111111",
			wantAllowed:   false,
			wantDecision:  "implicitDeny",
		},
		{
			name:      "explicit boundary deny still wins over direct grant",
			principal: user,
			policy:    resourcePolicy(`{"AWS":"arn:aws:iam::111111111111:user/alice"}`),
			boundaries: []Policy{mustPolicy(t, PolicyIdentity{Kind: PolicyKindPermissionsBoundary, ARN: "arn:aws:iam::111:policy/deny"},
				`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:GetObject","Resource":"*"}]}`)},
			resourceOwner: "111111111111",
			wantAllowed:   false,
			wantDecision:  "explicitDeny",
		},
		{
			name:          "cross-account direct grant still requires boundary allow",
			principal:     user,
			policy:        resourcePolicy(`{"AWS":"arn:aws:iam::111111111111:user/alice"}`),
			boundaries:    []Policy{boundaryImplicitDeny},
			resourceOwner: "222222222222",
			wantAllowed:   false,
			wantDecision:  "implicitDeny",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			decision := ev.Evaluate(EvaluationInput{
				Request: Request{
					Action:               "s3:GetObject",
					Resource:             "arn:aws:s3:::bucket/key",
					Principal:            tc.principal,
					ResourceOwnerAccount: tc.resourceOwner,
				},
				Identity: IdentityPolicies{
					PermissionsBoundary: tc.boundaries,
					Session:             tc.sessions,
				},
				ResourcePolicies: []Policy{tc.policy},
			})
			if decision.Allowed != tc.wantAllowed || decision.EvalDecision != tc.wantDecision {
				t.Fatalf("decision = %+v, want allowed=%v decision=%s", decision, tc.wantAllowed, tc.wantDecision)
			}
		})
	}
}
