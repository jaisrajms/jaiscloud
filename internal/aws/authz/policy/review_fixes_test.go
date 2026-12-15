package policy

import "testing"

func reviewPolicy(t *testing.T, kind PolicyKind, name, effect, action, resource string) Policy {
	t.Helper()
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"` + effect + `","Action":"` + action + `","Resource":"` + resource + `"}]}`
	p, err := ParsePolicy(doc, PolicyIdentity{Kind: kind, Name: name})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestEvaluatorIntersectsAllPermissionsBoundaries(t *testing.T) {
	identity := reviewPolicy(t, PolicyKindInline, "allow-s3", "Allow", "s3:GetObject", "*")
	boundaryAllow := reviewPolicy(t, PolicyKindPermissionsBoundary, "b1", "Allow", "s3:GetObject", "*")
	boundaryOther := reviewPolicy(t, PolicyKindPermissionsBoundary, "b2", "Allow", "s3:PutObject", "*")
	req := Request{
		Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k",
		Principal: PrincipalContext{Type: PrincipalTypeUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/a"},
	}
	dec := (&Evaluator{}).Evaluate(EvaluationInput{
		Request: req,
		Identity: IdentityPolicies{
			Identity:            []Policy{identity},
			PermissionsBoundary: []Policy{boundaryAllow, boundaryOther},
		},
	})
	if dec.Allowed || dec.EvalDecision != "implicitDeny" || dec.Reason == "" {
		t.Fatalf("boundary intersection should deny: %+v", dec)
	}
	// Both boundaries allowing grants the action.
	boundaryAllow2 := reviewPolicy(t, PolicyKindPermissionsBoundary, "b2", "Allow", "s3:GetObject", "*")
	dec = (&Evaluator{}).Evaluate(EvaluationInput{
		Request: req,
		Identity: IdentityPolicies{
			Identity:            []Policy{identity},
			PermissionsBoundary: []Policy{boundaryAllow, boundaryAllow2},
		},
	})
	if !dec.Allowed {
		t.Fatalf("both boundaries allowing should allow: %+v", dec)
	}
	// Explicit deny in any boundary wins.
	boundaryDeny := reviewPolicy(t, PolicyKindPermissionsBoundary, "b2", "Deny", "s3:GetObject", "*")
	dec = (&Evaluator{}).Evaluate(EvaluationInput{
		Request: req,
		Identity: IdentityPolicies{
			Identity:            []Policy{identity},
			PermissionsBoundary: []Policy{boundaryAllow, boundaryDeny},
		},
	})
	if dec.Allowed || dec.EvalDecision != "explicitDeny" || dec.DecidingPolicy == nil || dec.DecidingPolicy.Name != "b2" {
		t.Fatalf("boundary explicit deny = %+v", dec)
	}
}
