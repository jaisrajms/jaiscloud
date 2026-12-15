package authz

import (
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

func trustDoc(principal, action, condition string) string {
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":` + principal + `,"Action":"` + action + `"`
	if condition != "" {
		doc += `,"Condition":` + condition
	}
	doc += `}]}`
	return doc
}

func TestEvaluateTrustPolicyPrincipalsAndActions(t *testing.T) {
	roleARN := "arn:aws:iam::123456789012:role/app"
	user := policy.PrincipalContext{Type: policy.PrincipalTypeUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"}
	assumed := policy.PrincipalContext{Type: policy.PrincipalTypeAssumedRole, AccountID: "123456789012", ARN: "arn:aws:sts::123456789012:assumed-role/worker/session"}
	otherAccount := policy.PrincipalContext{Type: policy.PrincipalTypeUser, AccountID: "999999999999", ARN: "arn:aws:iam::999999999999:user/bob"}
	service := policy.PrincipalContext{Type: policy.PrincipalTypeService, Service: "lambda.amazonaws.com"}

	cases := []struct {
		name      string
		doc       string
		principal policy.PrincipalContext
		want      bool
	}{
		{
			"account allow",
			trustDoc(`{"AWS":"123456789012"}`, "sts:AssumeRole", ""),
			user, true,
		},
		{
			"account other denied",
			trustDoc(`{"AWS":"123456789012"}`, "sts:AssumeRole", ""),
			otherAccount, false,
		},
		{
			"role arn matches assumed role",
			trustDoc(`{"AWS":"arn:aws:iam::123456789012:role/worker"}`, "sts:AssumeRole", ""),
			assumed, true,
		},
		{
			"wildcard allow",
			trustDoc(`"*"`, "sts:AssumeRole", ""),
			policy.PrincipalContext{}, true,
		},
		{
			"service allow",
			trustDoc(`{"Service":"lambda.amazonaws.com"}`, "sts:AssumeRole", ""),
			service, true,
		},
		{
			"service mismatch",
			trustDoc(`{"Service":"ec2.amazonaws.com"}`, "sts:AssumeRole", ""),
			service, false,
		},
		{
			"service does not match user",
			trustDoc(`{"Service":"lambda.amazonaws.com"}`, "sts:AssumeRole", ""),
			user, false,
		},
		{
			"wrong action denied",
			trustDoc(`{"AWS":"123456789012"}`, "sts:AssumeRoleWithWebIdentity", ""),
			user, false,
		},
		{
			"no principal disallowed",
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole"}]}`,
			user, false,
		},
		{
			"explicit deny wins",
			`{"Version":"2012-10-17","Statement":[
				{"Effect":"Allow","Principal":{"AWS":"123456789012"},"Action":"sts:AssumeRole"},
				{"Effect":"Deny","Principal":{"AWS":"arn:aws:iam::123456789012:user/alice"},"Action":"sts:AssumeRole"}
			]}`,
			user, false,
		},
		{
			"malformed policy denied",
			`{bad`,
			user, false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := EvaluateTrustPolicy(TrustInput{
				PolicyDocument: tc.doc,
				RoleARN:        roleARN,
				Action:         "sts:AssumeRole",
				Principal:      tc.principal,
			})
			if d.Allowed != tc.want {
				t.Fatalf("Allowed = %v want %v (reason=%s, decision=%s)", d.Allowed, tc.want, d.Reason, d.Decision.EvalDecision)
			}
		})
	}
}

func TestEvaluateTrustPolicyFederatedAndConditions(t *testing.T) {
	roleARN := "arn:aws:iam::123456789012:role/app"
	issuer := "https://token.actions.githubusercontent.com"
	providerARN := "arn:aws:iam::123456789012:oidc-provider/token.actions.githubusercontent.com"
	doc := trustDoc(`{"Federated":"`+providerARN+`"}`, "sts:AssumeRoleWithWebIdentity", `{"StringEquals":{"token.actions.githubusercontent.com:repository":"acme/repo"}}`)
	claims := map[string]any{"iss": issuer, "sub": "repo:acme/repo:ref:refs/heads/main", "aud": "sts.amazonaws.com", "repository": "acme/repo"}
	arn := providerARN
	candidates := []string{issuer, "token.actions.githubusercontent.com", providerARN}
	in := TrustInput{
		PolicyDocument:      doc,
		RoleARN:             roleARN,
		Action:              "sts:AssumeRoleWithWebIdentity",
		FederatedPrincipals: candidates,
		Issuer:              issuer,
		OIDCClaims:          claims,
	}
	in.Principal = policy.PrincipalContext{Type: policy.PrincipalTypeFederated, ARN: arn, Federated: issuer, AccountID: "123456789012"}
	if d := EvaluateTrustPolicy(in); !d.Allowed {
		t.Fatalf("federated OIDC trust denied: %s", d.Reason)
	}
	// Wrong repository claim fails the condition.
	claimsBad := map[string]any{"iss": issuer, "sub": "repo:acme/other", "repository": "acme/other"}
	in.OIDCClaims = claimsBad
	if d := EvaluateTrustPolicy(in); d.Allowed {
		t.Fatal("federated OIDC trust allowed wrong repository condition")
	}
	// A federated caller must not match an AWS account principal even when
	// the account equals the role account.
	accountDoc := trustDoc(`{"AWS":"123456789012"}`, "sts:AssumeRoleWithWebIdentity", "")
	accountCheck := TrustInput{
		PolicyDocument:      accountDoc,
		RoleARN:             roleARN,
		Action:              "sts:AssumeRoleWithWebIdentity",
		Principal:           policy.PrincipalContext{Type: policy.PrincipalTypeFederated, ARN: providerARN, Federated: issuer, AccountID: "123456789012"},
		FederatedPrincipals: candidates,
		Issuer:              issuer,
		OIDCClaims:          claims,
	}
	if d := EvaluateTrustPolicy(accountCheck); d.Allowed {
		t.Fatal("federated caller matched an AWS account trust principal")
	}
	// Missing federated principal is denied even for a federated trust policy.
	in.Principal = policy.PrincipalContext{}
	in.FederatedPrincipals = []string{"arn:aws:iam::123456789012:oidc-provider/other.example.com"}
	if d := EvaluateTrustPolicy(in); d.Allowed {
		t.Fatal("trust allowed unmatched federated principal")
	}

	// ExternalId, session tags and unsupported condition operators.
	extDoc := trustDoc(`{"AWS":"123456789012"}`, "sts:AssumeRole", `{"StringEquals":{"sts:ExternalId":"ext-1"}}`)
	principal := policy.PrincipalContext{Type: policy.PrincipalTypeUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"}
	if d := EvaluateTrustPolicy(TrustInput{PolicyDocument: extDoc, RoleARN: roleARN, Action: "sts:AssumeRole", Principal: principal, ExternalID: "ext-1"}); !d.Allowed {
		t.Fatalf("external id match denied: %s", d.Reason)
	}
	if d := EvaluateTrustPolicy(TrustInput{PolicyDocument: extDoc, RoleARN: roleARN, Action: "sts:AssumeRole", Principal: principal, ExternalID: "wrong"}); d.Allowed {
		t.Fatal("external id mismatch allowed")
	}
	tagDoc := trustDoc(`{"AWS":"123456789012"}`, "sts:AssumeRole", `{"StringEquals":{"aws:RequestTag/env":"prod"}}`)
	if d := EvaluateTrustPolicy(TrustInput{PolicyDocument: tagDoc, RoleARN: roleARN, Action: "sts:AssumeRole", Principal: principal, SessionTags: map[string]string{"env": "prod"}}); !d.Allowed {
		t.Fatalf("session tag match denied: %s", d.Reason)
	}
	if d := EvaluateTrustPolicy(TrustInput{PolicyDocument: tagDoc, RoleARN: roleARN, Action: "sts:AssumeRole", Principal: principal, SessionTags: map[string]string{"env": "dev"}}); d.Allowed {
		t.Fatal("session tag mismatch allowed")
	}
	unsupported := trustDoc(`{"AWS":"123456789012"}`, "sts:AssumeRole", `{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}`)
	if d := EvaluateTrustPolicy(TrustInput{PolicyDocument: unsupported, RoleARN: roleARN, Action: "sts:AssumeRole", Principal: principal}); d.Allowed {
		t.Fatal("unsupported condition operator must fail closed")
	}
}

func TestEvaluateTrustPolicyFederatedExplicitDenyWinsOverWildcardAllow(t *testing.T) {
	roleARN := "arn:aws:iam::123456789012:role/app"
	providerARN := "arn:aws:iam::123456789012:oidc-provider/token.actions.githubusercontent.com"
	doc := `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Principal":"*","Action":"sts:AssumeRoleWithWebIdentity"},
		{"Effect":"Deny","Principal":{"Federated":"` + providerARN + `"},"Action":"sts:AssumeRoleWithWebIdentity"}
	]}`
	in := TrustInput{
		PolicyDocument:      doc,
		RoleARN:             roleARN,
		Action:              "sts:AssumeRoleWithWebIdentity",
		Principal:           policy.PrincipalContext{Type: policy.PrincipalTypeFederated, ARN: providerARN, Federated: "token.actions.githubusercontent.com"},
		FederatedPrincipals: []string{"token.actions.githubusercontent.com", providerARN},
	}
	d := EvaluateTrustPolicy(in)
	if d.Allowed || d.Decision.EvalDecision != "explicitDeny" {
		t.Fatalf("explicit deny on federated candidate must override wildcard allow: allowed=%v decision=%s", d.Allowed, d.Decision.EvalDecision)
	}
}

func TestEvaluateTrustPolicyIPAddressAndRoleArnConditions(t *testing.T) {
	roleARN := "arn:aws:iam::123456789012:role/app"
	principal := policy.PrincipalContext{Type: policy.PrincipalTypeUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"}
	ipDoc := trustDoc(`{"AWS":"123456789012"}`, "sts:AssumeRole", `{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}`)
	base := policy.MustMapContext(map[string]any{"aws:SourceIp": "10.1.2.3"})
	if d := EvaluateTrustPolicy(TrustInput{PolicyDocument: ipDoc, RoleARN: roleARN, Action: "sts:AssumeRole", Principal: principal, BaseContext: base}); !d.Allowed {
		t.Fatalf("IpAddress trust condition should allow 10.1.2.3: %s", d.Reason)
	}
	base = policy.MustMapContext(map[string]any{"aws:SourceIp": "203.0.113.5"})
	if d := EvaluateTrustPolicy(TrustInput{PolicyDocument: ipDoc, RoleARN: roleARN, Action: "sts:AssumeRole", Principal: principal, BaseContext: base}); d.Allowed {
		t.Fatal("IpAddress trust condition allowed outside CIDR")
	}
	notIPDoc := trustDoc(`{"AWS":"123456789012"}`, "sts:AssumeRole", `{"NotIpAddress":{"aws:SourceIp":"10.0.0.0/8"}}`)
	base = policy.MustMapContext(map[string]any{"aws:SourceIp": "203.0.113.5"})
	if d := EvaluateTrustPolicy(TrustInput{PolicyDocument: notIPDoc, RoleARN: roleARN, Action: "sts:AssumeRole", Principal: principal, BaseContext: base}); !d.Allowed {
		t.Fatalf("NotIpAddress trust condition should allow outside CIDR: %s", d.Reason)
	}

	rolePrincipal := policy.PrincipalContext{
		Type: policy.PrincipalTypeAssumedRole, AccountID: "123456789012",
		ARN: "arn:aws:sts::123456789012:assumed-role/app/session",
	}
	arnDoc := trustDoc(`{"AWS":"123456789012"}`, "sts:AssumeRole", `{"ArnEquals":{"aws:PrincipalArn":"arn:aws:iam::123456789012:role/app"}}`)
	base = policy.MustMapContext(map[string]any{"aws:PrincipalArn": "arn:aws:iam::123456789012:role/app"})
	if d := EvaluateTrustPolicy(TrustInput{
		PolicyDocument: arnDoc, RoleARN: roleARN, Action: "sts:AssumeRole",
		Principal: rolePrincipal, PrincipalRoleARN: "arn:aws:iam::123456789012:role/app", BaseContext: base,
	}); !d.Allowed {
		t.Fatalf("assumed-role aws:PrincipalArn condition should use role ARN: %s", d.Reason)
	}
}

func TestEvaluateTrustPolicyOIDCClaimPrefixNormalization(t *testing.T) {
	roleARN := "arn:aws:iam::123456789012:role/app"
	providerARN := "arn:aws:iam::123456789012:oidc-provider/token.actions.githubusercontent.com"
	doc := trustDoc(`{"Federated":"`+providerARN+`"}`, "sts:AssumeRoleWithWebIdentity",
		`{"StringEquals":{"token.actions.githubusercontent.com:repository":"acme/repo"}}`)
	claims := map[string]any{"iss": "https://token.actions.githubusercontent.com/", "repository": "acme/repo"}
	in := TrustInput{
		PolicyDocument:      doc,
		RoleARN:             roleARN,
		Action:              "sts:AssumeRoleWithWebIdentity",
		Principal:           policy.PrincipalContext{Type: policy.PrincipalTypeFederated, ARN: providerARN, Federated: "token.actions.githubusercontent.com"},
		FederatedPrincipals: []string{"token.actions.githubusercontent.com", providerARN},
		Issuer:              "https://token.actions.githubusercontent.com/",
		OIDCClaims:          claims,
	}
	if d := EvaluateTrustPolicy(in); !d.Allowed {
		t.Fatalf("trailing-slash issuer claim prefix should normalize: %s", d.Reason)
	}
}
