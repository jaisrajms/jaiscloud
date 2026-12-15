package policy

import "testing"

func TestPrincipalBlockMatches(t *testing.T) {
	user := PrincipalContext{AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice", Type: PrincipalTypeUser}
	role := PrincipalContext{AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:role/app", Type: PrincipalTypeRole}
	assumed := PrincipalContext{AccountID: "123456789012", ARN: "arn:aws:sts::123456789012:assumed-role/app/session", Type: PrincipalTypeAssumedRole}
	otherAccount := PrincipalContext{AccountID: "999999999999", ARN: "arn:aws:iam::999999999999:user/bob", Type: PrincipalTypeUser}
	service := PrincipalContext{Type: PrincipalTypeService, Service: "s3.amazonaws.com"}
	anonymous := PrincipalContext{}

	cases := []struct {
		name      string
		principal *PrincipalBlock
		ctx       PrincipalContext
		want      bool
	}{
		{"any", &PrincipalBlock{Any: true}, anonymous, true},
		{"any service", &PrincipalBlock{Any: true}, service, true},
		{"account id matches user", &PrincipalBlock{AWS: []string{"123456789012"}}, user, true},
		{"account id matches assumed role", &PrincipalBlock{AWS: []string{"123456789012"}}, assumed, true},
		{"account id other", &PrincipalBlock{AWS: []string{"123456789012"}}, otherAccount, false},
		{"root arn matches account", &PrincipalBlock{AWS: []string{"arn:aws:iam::123456789012:root"}}, role, true},
		{"root arn wildcard account", &PrincipalBlock{AWS: []string{"arn:aws:iam::*:root"}}, otherAccount, true},
		{"root arn other account", &PrincipalBlock{AWS: []string{"arn:aws:iam::123456789012:root"}}, otherAccount, false},
		{"user arn exact", &PrincipalBlock{AWS: []string{"arn:aws:iam::123456789012:user/alice"}}, user, true},
		{"user arn mismatch", &PrincipalBlock{AWS: []string{"arn:aws:iam::123456789012:user/bob"}}, user, false},
		{"role wildcard arn", &PrincipalBlock{AWS: []string{"arn:aws:iam::123456789012:role/*"}}, role, true},
		{"role arn matches assumed role", &PrincipalBlock{AWS: []string{"arn:aws:iam::123456789012:role/app"}}, assumed, true},
		{"wildcard arn", &PrincipalBlock{AWS: []string{"arn:aws:iam::*:user/*"}}, otherAccount, true},
		{"aws principal not service", &PrincipalBlock{AWS: []string{"*"}}, service, true},
		{"service exact", &PrincipalBlock{Service: []string{"s3.amazonaws.com"}}, service, true},
		{"service case insensitive", &PrincipalBlock{Service: []string{"S3.AMAZONAWS.COM"}}, service, true},
		{"service mismatch", &PrincipalBlock{Service: []string{"sns.amazonaws.com"}}, service, false},
		{"service not user", &PrincipalBlock{Service: []string{"s3.amazonaws.com"}}, user, false},
		{"federated", &PrincipalBlock{Federated: []string{"cognito-identity.amazonaws.com"}},
			PrincipalContext{Type: PrincipalTypeFederated, Federated: "cognito-identity.amazonaws.com"}, true},
		{"federated mismatch", &PrincipalBlock{Federated: []string{"cognito-identity.amazonaws.com"}}, user, false},
		{"canonical user", &PrincipalBlock{CanonicalUser: []string{"79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be"}},
			PrincipalContext{CanonicalUser: "79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be"}, true},
		{"canonical user mismatch", &PrincipalBlock{CanonicalUser: []string{"abc"}}, user, false},
		{"empty block", &PrincipalBlock{}, user, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.principal.Matches(tc.ctx); got != tc.want {
				t.Fatalf("Matches = %v want %v", got, tc.want)
			}
		})
	}
}

func TestStatementPrincipalMatches(t *testing.T) {
	user := PrincipalContext{AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice", Type: PrincipalTypeUser}
	stmt := Statement{Principal: &PrincipalBlock{AWS: []string{"123456789012"}}}
	if !stmt.PrincipalMatches(user, true) {
		t.Fatal("expected principal match")
	}
	if !stmt.PrincipalMatches(user, false) {
		t.Fatal("expected principal match when not required")
	}
	noPrincipal := Statement{}
	if noPrincipal.PrincipalMatches(user, true) {
		t.Fatal("resource statement without principal must not apply")
	}
	if !noPrincipal.PrincipalMatches(user, false) {
		t.Fatal("identity statement without principal should apply")
	}
	notPrincipal := Statement{NotPrincipal: &PrincipalBlock{AWS: []string{"123456789012"}}}
	if notPrincipal.PrincipalMatches(user, true) {
		t.Fatal("NotPrincipal should not match excluded user")
	}
	other := PrincipalContext{AccountID: "999999999999", ARN: "arn:aws:iam::999999999999:user/bob", Type: PrincipalTypeUser}
	if !notPrincipal.PrincipalMatches(other, true) {
		t.Fatal("NotPrincipal should match non-excluded user")
	}
}

func TestPrincipalFromARN(t *testing.T) {
	cases := []struct {
		arn      string
		wantType PrincipalType
		wantAcct string
	}{
		{"arn:aws:iam::123456789012:user/alice", PrincipalTypeUser, "123456789012"},
		{"arn:aws:iam::123456789012:role/app", PrincipalTypeRole, "123456789012"},
		{"arn:aws:iam::123456789012:root", PrincipalTypeRoot, "123456789012"},
		{"arn:aws:sts::123456789012:assumed-role/app/session", PrincipalTypeAssumedRole, "123456789012"},
		{"not-an-arn", "", ""},
	}
	for _, tc := range cases {
		ctx := PrincipalFromARN(tc.arn)
		if ctx.Type != tc.wantType || ctx.AccountID != tc.wantAcct {
			t.Fatalf("PrincipalFromARN(%q) = %+v", tc.arn, ctx)
		}
	}
	if !(PrincipalContext{}).IsAnonymous() {
		t.Fatal("empty principal should be anonymous")
	}
}

func TestTypedPrincipalWildcardsAreScoped(t *testing.T) {
	parsePrincipalBlock := func(t *testing.T, doc string) *PrincipalBlock {
		t.Helper()
		d, err := ParseDocument(doc)
		if err != nil {
			t.Fatalf("ParseDocument: %v", err)
		}
		return d.Statement[0].Principal
	}
	service := PrincipalContext{Type: PrincipalTypeService, Service: "s3.amazonaws.com"}
	canonical := PrincipalContext{CanonicalUser: "79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be"}
	federated := PrincipalContext{Type: PrincipalTypeFederated, Federated: "cognito-identity.amazonaws.com"}
	user := PrincipalContext{AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice", Type: PrincipalTypeUser}
	anonymous := PrincipalContext{}

	serviceWildcard := parsePrincipalBlock(t, `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Principal":{"Service":"*"}}]}`)
	if !serviceWildcard.Matches(service) {
		t.Fatal("Service wildcard should match service principal")
	}
	for _, other := range []PrincipalContext{user, anonymous, canonical, federated} {
		if serviceWildcard.Matches(other) {
			t.Fatalf("Service wildcard must not match %+v", other)
		}
	}

	canonicalWildcard := parsePrincipalBlock(t, `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Principal":{"CanonicalUser":"*"}}]}`)
	if !canonicalWildcard.Matches(canonical) {
		t.Fatal("CanonicalUser wildcard should match canonical user")
	}
	for _, other := range []PrincipalContext{user, anonymous, service, federated} {
		if canonicalWildcard.Matches(other) {
			t.Fatalf("CanonicalUser wildcard must not match %+v", other)
		}
	}

	federatedWildcard := parsePrincipalBlock(t, `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Principal":{"Federated":"*"}}]}`)
	if !federatedWildcard.Matches(federated) {
		t.Fatal("Federated wildcard should match federated principal")
	}
	for _, other := range []PrincipalContext{user, anonymous, service, canonical} {
		if federatedWildcard.Matches(other) {
			t.Fatalf("Federated wildcard must not match %+v", other)
		}
	}

	broadAWS := parsePrincipalBlock(t, `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Principal":{"AWS":"*"}}]}`)
	broadStar := parsePrincipalBlock(t, `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Principal":"*"}]}`)
	for _, other := range []PrincipalContext{user, anonymous, service, canonical, federated} {
		if !broadAWS.Matches(other) {
			t.Fatalf("AWS wildcard should match %+v", other)
		}
		if !broadStar.Matches(other) {
			t.Fatalf("Principal * should match %+v", other)
		}
	}
}
