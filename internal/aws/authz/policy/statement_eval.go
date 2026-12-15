package policy

import (
	"fmt"
	"sort"
	"strings"
)

// EvaluatePolicyDocument evaluates one parsed policy document on its own.
// It is intended for policies that are evaluated as principals/resource
// policies (trust policies, resource-based policies and unit tests): every
// statement must carry a Principal or NotPrincipal to match, explicit Deny
// wins, an Allow permits the request and absence of an allow is an implicit
// denial. Conditions fail closed on unsupported operators or missing context
// keys in the same way as Evaluator.
func EvaluatePolicyDocument(pol Policy, req Request) Decision {
	if strings.TrimSpace(req.Action) == "" {
		return implicitDeny("request has no action", nil, nil, nil, nil)
	}
	if req.Resource == "" {
		req.Resource = "*"
	}
	missing := map[string]string{}
	var matched []StatementMatch
	var allow *StatementMatch
	for idx, stmt := range pol.Document.Statement {
		ok, err := statementMatches(stmt, pol.Document, req, true, missing)
		if err != nil {
			reason := fmt.Sprintf("condition evaluation failed: %v", err)
			if stmt.Effect == EffectDeny {
				m := StatementMatch{
					PolicyIdentity: pol.Identity,
					PolicyClass:    ClassResource,
					StatementIndex: idx,
					Sid:            stmt.Sid,
					Effect:         EffectDeny,
				}
				d := Decision{
					Allowed:            false,
					EvalDecision:       "explicitDeny",
					Reason:             reason,
					DecidingPolicy:     copyIdentity(pol.Identity),
					DecidingStatement:  &m,
					MatchedStatements:  matched,
					EvaluationError:    err.Error(),
					MissingContextKeys: missingKeys(missing),
				}
				return d
			}
			d := implicitDeny(reason, copyIdentity(pol.Identity), &StatementMatch{
				PolicyIdentity: pol.Identity,
				PolicyClass:    ClassResource,
				StatementIndex: idx,
				Sid:            stmt.Sid,
				Effect:         stmt.Effect,
			}, matched, missingKeys(missing))
			d.EvaluationError = err.Error()
			return d
		}
		if !ok {
			continue
		}
		m := StatementMatch{
			PolicyIdentity: pol.Identity,
			PolicyClass:    ClassResource,
			StatementIndex: idx,
			Sid:            stmt.Sid,
			Effect:         stmt.Effect,
		}
		matched = append(matched, m)
		if stmt.Effect == EffectDeny {
			return explicitDenyDecision(&m, matched, missingKeys(missing))
		}
		if allow == nil {
			mCopy := m
			allow = &mCopy
		}
	}
	missingList := missingKeys(missing)
	sort.Strings(missingList)
	if allow != nil {
		return Decision{
			Allowed:            true,
			EvalDecision:       "allowed",
			Reason:             fmt.Sprintf("allowed by %s", pol.Identity.Describe()),
			DecidingPolicy:     allow.PolicyIdentityPtr(),
			DecidingStatement:  allow,
			MatchedStatements:  matched,
			MissingContextKeys: missingList,
		}
	}
	return implicitDeny("no policy statement allows the request", nil, nil, matched, missingList)
}
