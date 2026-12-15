package iam_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/store"
)

func TestIAMProviderTrustAndInstanceProfileLookups(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	p := iam.New(rs)
	routes := p.Routes()
	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	role := callIAM(t, routes, "CreateRole", map[string]any{
		"RoleName": "exec", "AssumeRolePolicyDocument": trust,
	})["Role"].(map[string]any)
	roleARN := role["Arn"].(string)

	doc, found, err := p.AssumeRolePolicyDocument(context.Background(), "000000000000", roleARN)
	if err != nil || !found || doc != trust {
		t.Fatalf("AssumeRolePolicyDocument = %q, %v, %v", doc, found, err)
	}
	if _, found, err := p.AssumeRolePolicyDocument(context.Background(), "000000000000", "arn:aws:iam::000000000000:role/missing"); err != nil || found {
		t.Fatalf("missing role trust lookup = found=%v err=%v", found, err)
	}

	callIAM(t, routes, "CreateInstanceProfile", map[string]any{"InstanceProfileName": "profile"})
	callIAM(t, routes, "AddRoleToInstanceProfile", map[string]any{
		"InstanceProfileName": "profile", "RoleName": "exec",
	})
	roles, found, err := p.RolesForInstanceProfile(context.Background(), "000000000000", "profile")
	if err != nil || !found || len(roles) != 1 || roles[0] != roleARN {
		t.Fatalf("RolesForInstanceProfile = %v, found=%v, err=%v", roles, found, err)
	}
	roles, found, err = p.RolesForInstanceProfile(context.Background(), "000000000000", "arn:aws:iam::000000000000:instance-profile/profile")
	if err != nil || !found || len(roles) != 1 || roles[0] != roleARN {
		t.Fatalf("RolesForInstanceProfile by ARN = %v, found=%v, err=%v", roles, found, err)
	}

	// Path-bearing role lookup uses stored ARN, not a fabricated root-path ARN.
	pathRole := callIAM(t, routes, "CreateRole", map[string]any{
		"RoleName": "admin", "Path": "/team/", "AssumeRolePolicyDocument": trust,
	})["Role"].(map[string]any)
	callIAM(t, routes, "CreateInstanceProfile", map[string]any{"InstanceProfileName": "path-profile"})
	callIAM(t, routes, "AddRoleToInstanceProfile", map[string]any{
		"InstanceProfileName": "path-profile", "RoleName": "admin",
	})
	roles, found, err = p.RolesForInstanceProfile(context.Background(), "000000000000", "path-profile")
	if err != nil || !found || len(roles) != 1 || roles[0] != pathRole["Arn"].(string) {
		t.Fatalf("path role lookup = %v, found=%v, err=%v want %v", roles, found, err, pathRole["Arn"])
	}

	// A profile referencing a missing role propagates an error rather than
	// fabricating a role ARN.
	callIAM(t, routes, "CreateInstanceProfile", map[string]any{"InstanceProfileName": "broken-profile"})
	callIAM(t, routes, "AddRoleToInstanceProfile", map[string]any{
		"InstanceProfileName": "broken-profile", "RoleName": "does-not-exist",
	})
	if roles, found, err := p.RolesForInstanceProfile(context.Background(), "000000000000", "broken-profile"); err == nil || !found || len(roles) != 0 {
		t.Fatalf("missing role lookup = %v found=%v err=%v", roles, found, err)
	}
}

func TestPassRoleWithRealIAMPolicyCollection(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	p := iam.New(rs)
	routes := p.Routes()
	role := callIAM(t, routes, "CreateRole", map[string]any{
		"RoleName":                 "lambda-exec",
		"AssumeRolePolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}`,
	})["Role"].(map[string]any)
	roleARN := role["Arn"].(string)
	user := callIAM(t, routes, "CreateUser", map[string]any{"UserName": "alice"})["User"].(map[string]any)
	userARN := user["Arn"].(string)
	callIAM(t, routes, "PutUserPolicy", map[string]any{
		"UserName": "alice", "PolicyName": "pass-lambda-role",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:PassRole","Resource":"` + roleARN + `","Condition":{"StringEquals":{"iam:PassedToService":"lambda.amazonaws.com"}}}]}`,
	})

	tables, err := authz.NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	authorizer := authz.NewPassRoleAuthorizer(tables)
	authorizer.Policies = p
	req := authz.Request{
		Service: "lambda", Action: "CreateFunction", Region: "us-east-1", AccountID: "000000000000",
		Params: map[string]any{"FunctionName": "fn", "Role": roleARN},
	}
	principal := authz.Principal{
		Kind: authz.PrincipalUser, AccountID: "000000000000", ARN: userARN, UserName: "alice",
	}
	decision := authorizer.Check(context.Background(), authz.PassRoleInput{
		Request: req, Principal: principal,
	})
	if !decision.Applicable || !decision.Allowed || len(decision.Checks) != 1 {
		t.Fatalf("real IAM policy PassRole allowed decision = %+v", decision)
	}

	// A second user with no policy is denied.
	callIAM(t, routes, "CreateUser", map[string]any{"UserName": "bob"})
	decision = authorizer.Check(context.Background(), authz.PassRoleInput{
		Request: req,
		Principal: authz.Principal{
			Kind: authz.PrincipalUser, AccountID: "000000000000",
			ARN: "arn:aws:iam::000000000000:user/bob", UserName: "bob",
		},
	})
	if decision.Allowed || len(decision.Denied) != 1 {
		t.Fatalf("user without policy should be denied: %+v", decision)
	}
}

func TestPassRoleWithRealIAMPolicyCollectionAssumedRole(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	p := iam.New(rs)
	routes := p.Routes()
	target := callIAM(t, routes, "CreateRole", map[string]any{
		"RoleName":                 "lambda-exec",
		"AssumeRolePolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}`,
	})["Role"].(map[string]any)
	targetARN := target["Arn"].(string)
	caller := callIAM(t, routes, "CreateRole", map[string]any{
		"RoleName": "caller", "Path": "/team/",
		"AssumeRolePolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"000000000000"},"Action":"sts:AssumeRole"}]}`,
	})["Role"].(map[string]any)
	callerARN := caller["Arn"].(string)
	callIAM(t, routes, "PutRolePolicy", map[string]any{
		"RoleName": "caller", "PolicyName": "pass-role",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:PassRole","Resource":"` + targetARN + `","Condition":{"StringEquals":{"iam:PassedToService":"lambda.amazonaws.com"}}}]}`,
	})

	r, err := authz.NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	authorizer := authz.NewPassRoleAuthorizer(r)
	authorizer.Policies = p
	decision := authorizer.Check(context.Background(), authz.PassRoleInput{
		Request: authz.Request{
			Service: "lambda", Action: "CreateFunction", Region: "us-east-1", AccountID: "000000000000",
			Params: map[string]any{"FunctionName": "fn", "Role": targetARN},
		},
		Principal: authz.Principal{
			Kind: authz.PrincipalAssumedRole, AccountID: "000000000000",
			ARN:     "arn:aws:sts::000000000000:assumed-role/caller/session",
			RoleARN: callerARN, RoleSessionName: "session",
		},
	})
	if !decision.Allowed || len(decision.Checks) != 1 {
		t.Fatalf("assumed-role PassRole with real IAM policies = %+v", decision)
	}
}
