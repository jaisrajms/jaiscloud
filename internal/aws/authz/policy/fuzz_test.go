package policy

import (
	"testing"
)

func FuzzParseDocument(f *testing.F) {
	seeds := []string{
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`,
		`{"Statement":{"Effect":"Deny","NotAction":"iam:*","NotResource":"arn:aws:s3:::x/*","Principal":{"AWS":"123456789012"},"Condition":{"StringLike":{"s3:prefix":"a/*"},"Null":{"aws:TokenIssueTime":"true"}},"Version":"2008-10-17"}}`,
		`{"Statement":[{"Effect":"Allow","Action":["s3:*"],"Resource":["*"],"Condition":{"ForAllValues:StringEquals":{"aws:TagKeys":["a","b"]},{"ForAnyValue:StringLikeIfExists":{"aws:ResourceTag/x":"*"}}]}}`,
		`{"Statement":[`,
		`null`,
		`[]`,
		`{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Principal":{"AWS":["*","arn:aws:iam::*:root"]}}]}`,
		`{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"NumericLessThan":{"s3:max-keys":1e309}}}]}`,
	}
	for _, seed := range seeds {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		doc, err := ParseDocument(raw)
		if err != nil {
			return
		}
		// Evaluating every parsed document must never panic, even with an
		// adversarial context and malformed-looking conditions.
		ctx := MustMapContext(map[string]any{
			"aws:username":        "alice",
			"aws:TagKeys":         []string{"a", "b"},
			"aws:SourceArn":       "arn:aws:s3:::bucket/key",
			"s3:max-keys":         "10",
			"aws:SecureTransport": true,
			"aws:TokenIssueTime":  "",
		})
		ev := &Evaluator{}
		for _, stmt := range doc.Statement {
			for _, cond := range stmt.Conditions {
				_, _ = parseConditionOperator(cond.Operator)
			}
		}
		_ = ev.Evaluate(EvaluationInput{
			Request: Request{
				Action:   "s3:GetObject",
				Resource: "arn:aws:s3:::bucket/key",
				Principal: PrincipalContext{
					AccountID: "123456789012",
					ARN:       "arn:aws:iam::123456789012:user/alice",
					Type:      PrincipalTypeUser,
				},
				Context: ctx,
			},
			Identity: IdentityPolicies{Identity: []Policy{{
				Identity: PolicyIdentity{Kind: PolicyKindInline, Name: "fuzz"},
				Document: doc,
			}}},
		})
	})
}

func FuzzConditionEvaluation(f *testing.F) {
	f.Add("StringEquals", "aws:username", "alice", "alice")
	f.Add("ForAllValues:StringLike", "aws:TagKeys", "a/*", "a/b")
	f.Add("NumericLessThan", "s3:max-keys", "10", "9")
	f.Add("ArnLike", "aws:SourceArn", "arn:aws:s3:::b/*", "arn:aws:s3:::b/k")
	f.Add("Bogus", "k", "v", "v")
	f.Fuzz(func(t *testing.T, op, key, policyValue, ctxValue string) {
		doc := &Document{
			Version: "2012-10-17",
			Statement: []Statement{{
				Effect:   EffectAllow,
				Action:   []string{"*"},
				Resource: []string{"*"},
				Conditions: []ConditionEntry{{
					Operator: op,
					Key:      key,
					Values:   []string{policyValue},
				}},
			}},
		}
		ctx := &MapContext{values: map[string]ContextValue{
			normalizeKey(key): {Values: []string{ctxValue}},
		}}
		ev := &Evaluator{}
		_ = ev.Evaluate(EvaluationInput{
			Request: Request{
				Action:   "s3:GetObject",
				Resource: "arn:aws:s3:::bucket/key",
				Context:  ctx,
			},
			Identity: IdentityPolicies{Identity: []Policy{{
				Identity: PolicyIdentity{Kind: PolicyKindInline, Name: "fuzz"},
				Document: *doc,
			}}},
		})
	})
}
