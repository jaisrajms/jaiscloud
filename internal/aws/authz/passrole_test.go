package authz

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

func mustInline(t *testing.T, doc string) policy.Policy {
	t.Helper()
	p, err := policy.ParsePolicy(doc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "test"})
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	return p
}

func allowPassRoleDocs(t *testing.T, resources []string, passedTo string) policy.IdentityPolicies {
	t.Helper()
	res := ""
	for i, r := range resources {
		if i > 0 {
			res += ","
		}
		res += `"` + r + `"`
	}
	cond := ""
	if passedTo != "" {
		cond = `,"Condition":{"StringEquals":{"iam:PassedToService":"` + passedTo + `"}}`
	}
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:PassRole","Resource":[` + res + `]` + cond + `}]}`
	return policy.IdentityPolicies{Identity: []policy.Policy{mustInline(t, doc)}}
}

type stubTaskDefLookup struct {
	roles map[string][]string
	found bool
}

func (s *stubTaskDefLookup) RolesForInstanceProfile(_ context.Context, _, identifier string) ([]string, bool, error) {
	if roles, ok := s.roles[identifier]; ok {
		return roles, true, nil
	}
	return nil, s.found, nil
}

func (s *stubTaskDefLookup) RolesForTaskDefinition(_ context.Context, _, _, identifier string) ([]string, bool, error) {
	if roles, ok := s.roles[identifier]; ok {
		return roles, true, nil
	}
	return nil, s.found, nil
}

func TestPassRoleLambdaAllowedAndDenied(t *testing.T) {
	r := testResolver(t)
	roleARN := "arn:aws:iam::123456789012:role/lambda-exec"
	req := Request{
		Service: "lambda", Action: "CreateFunction", Region: "us-east-1", AccountID: "123456789012",
		Params: map[string]any{"FunctionName": "fn", "Role": roleARN},
	}
	authorizer := NewPassRoleAuthorizer(r)
	identities := allowPassRoleDocs(t, []string{roleARN}, "lambda.amazonaws.com")
	res := authorizer.Check(context.Background(), PassRoleInput{
		Request:          req,
		Principal:        Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"},
		IdentityPolicies: &identities,
	})
	if !res.Applicable || !res.Allowed || len(res.Checks) != 1 || res.Checks[0].Resource != roleARN || res.Checks[0].PassedToService != "lambda.amazonaws.com" {
		t.Fatalf("allowed PassRole decision = %+v", res)
	}

	// Wrong passed-to service condition denies.
	identities = allowPassRoleDocs(t, []string{roleARN}, "ec2.amazonaws.com")
	res = authorizer.Check(context.Background(), PassRoleInput{
		Request:          req,
		Principal:        Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"},
		IdentityPolicies: &identities,
	})
	if res.Allowed || len(res.Denied) != 1 {
		t.Fatalf("wrong passed-to service should deny: %+v", res)
	}

	// Wrong role resource denies.
	identities = allowPassRoleDocs(t, []string{"arn:aws:iam::123456789012:role/other"}, "lambda.amazonaws.com")
	res = authorizer.Check(context.Background(), PassRoleInput{
		Request:          req,
		Principal:        Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"},
		IdentityPolicies: &identities,
	})
	if res.Allowed || len(res.Denied) != 1 {
		t.Fatalf("wrong role resource should deny: %+v", res)
	}

	// No policy -> implicit deny.
	res = authorizer.Check(context.Background(), PassRoleInput{
		Request:          req,
		Principal:        Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"},
		IdentityPolicies: &policy.IdentityPolicies{},
	})
	if res.Allowed {
		t.Fatalf("empty policies should deny: %+v", res)
	}

	// Root is allowed.
	res = authorizer.Check(context.Background(), PassRoleInput{
		Request:   req,
		Principal: Principal{Kind: PrincipalRoot, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:root"},
	})
	if !res.Allowed {
		t.Fatalf("root PassRole should be allowed: %+v", res)
	}

	// Operations without PassRole are not applicable.
	res = authorizer.Check(context.Background(), PassRoleInput{
		Request:   Request{Service: "lambda", Action: "GetFunction", Region: "us-east-1", AccountID: "123456789012", Params: map[string]any{"FunctionName": "fn"}},
		Principal: Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"},
	})
	if res.Applicable || !res.Allowed {
		t.Fatalf("non-PassRole operation decision = %+v", res)
	}

	// Table notRead gap is surfaced explicitly.
	res = authorizer.Check(context.Background(), PassRoleInput{
		Request:   Request{Service: "glue", Action: "GetJob", Region: "us-east-1", AccountID: "123456789012", Params: map[string]any{"JobName": "j"}},
		Principal: Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"},
	})
	if res.Applicable || res.UnreadReason == "" {
		t.Fatalf("notRead PassRole decision = %+v", res)
	}
}

func TestPassRoleIAMAddRoleToInstanceProfile(t *testing.T) {
	r := testResolver(t)
	roleARN := "arn:aws:iam::123456789012:role/ec2-role"
	req := Request{
		Service: "iam", Action: "AddRoleToInstanceProfile", Region: "us-east-1", AccountID: "123456789012",
		Params: map[string]any{"InstanceProfileName": "profile", "RoleName": "ec2-role"},
	}
	identities := allowPassRoleDocs(t, []string{roleARN}, "ec2.amazonaws.com")
	res := NewPassRoleAuthorizer(r).Check(context.Background(), PassRoleInput{
		Request:          req,
		Principal:        Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"},
		IdentityPolicies: &identities,
	})
	if !res.Applicable || !res.Allowed || len(res.Checks) != 1 || res.Checks[0].Resource != roleARN {
		t.Fatalf("IAM AddRoleToInstanceProfile PassRole = %+v", res)
	}
}

func TestPassRoleIndirectInstanceProfileAndTaskDefinition(t *testing.T) {
	r := testResolver(t)
	roleARN := "arn:aws:iam::123456789012:role/workload"
	lookup := &stubTaskDefLookup{roles: map[string][]string{
		"profile":       {roleARN},
		"taskdef:3":     {roleARN},
		"taskdef-roles": {roleARN},
	}}
	identities := allowPassRoleDocs(t, []string{roleARN}, "ec2.amazonaws.com")
	authorizer := NewPassRoleAuthorizer(r)
	authorizer.RoleLookup = lookup
	res := authorizer.Check(context.Background(), PassRoleInput{
		Request: Request{
			Service: "ec2", Action: "RunInstances", Region: "us-east-1", AccountID: "123456789012",
			Params: map[string]any{"ImageId": "ami-1", "IamInstanceProfile.Name": "profile"},
		},
		Principal:        Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"},
		IdentityPolicies: &identities,
	})
	if !res.Allowed || len(res.Checks) != 1 || res.Checks[0].Resource != roleARN {
		t.Fatalf("EC2 RunInstances instance-profile PassRole = %+v", res)
	}

	// Missing lookup must fail closed.
	res = NewPassRoleAuthorizer(r).Check(context.Background(), PassRoleInput{
		Request: Request{
			Service: "ec2", Action: "RunInstances", Region: "us-east-1", AccountID: "123456789012",
			Params: map[string]any{"ImageId": "ami-1", "IamInstanceProfile.Name": "profile"},
		},
		Principal:        Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"},
		IdentityPolicies: &identities,
	})
	if res.Allowed || len(res.Unresolved) != 1 {
		t.Fatalf("instance profile without lookup should be unresolved/denied: %+v", res)
	}

	// ECS RunTask taskDefinition lookup.
	ecsIdentities := allowPassRoleDocs(t, []string{roleARN}, "ecs-tasks.amazonaws.com")
	authorizer = NewPassRoleAuthorizer(r)
	authorizer.TaskDefinitionLookup = lookup
	res = authorizer.Check(context.Background(), PassRoleInput{
		Request: Request{
			Service: "ecs", Action: "RunTask", Region: "us-east-1", AccountID: "123456789012",
			Params: map[string]any{"taskDefinition": "taskdef:3", "cluster": "default"},
		},
		Principal:        Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"},
		IdentityPolicies: &ecsIdentities,
	})
	if !res.Allowed || len(res.Checks) != 1 || res.Checks[0].PassedToService != "ecs-tasks.amazonaws.com" {
		t.Fatalf("ECS RunTask taskDefinition PassRole = %+v", res)
	}
}

func TestPassRoleCoreServices(t *testing.T) {
	r := testResolver(t)
	principal := Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"}
	role1 := "arn:aws:iam::123456789012:role/role1"
	role2 := "arn:aws:iam::123456789012:role/role2"
	authorizer := NewPassRoleAuthorizer(r)

	// ECS RegisterTaskDefinition: both taskRoleArn and executionRoleArn.
	identities := allowPassRoleDocs(t, []string{role1, role2}, "ecs-tasks.amazonaws.com")
	res := authorizer.Check(context.Background(), PassRoleInput{
		Request: Request{
			Service: "ecs", Action: "RegisterTaskDefinition", Region: "us-east-1", AccountID: "123456789012",
			Params: map[string]any{"family": "web", "taskRoleArn": role1, "executionRoleArn": role2},
		},
		Principal: principal, IdentityPolicies: &identities,
	})
	if !res.Allowed || len(res.Checks) != 2 {
		t.Fatalf("ECS RegisterTaskDefinition PassRole = %+v", res)
	}

	// Step Functions CreateStateMachine.
	identities = allowPassRoleDocs(t, []string{role1}, "states.amazonaws.com")
	res = authorizer.Check(context.Background(), PassRoleInput{
		Request: Request{
			Service: "states", Action: "CreateStateMachine", Region: "us-east-1", AccountID: "123456789012",
			Params: map[string]any{"name": "workflow", "roleArn": role1},
		},
		Principal: principal, IdentityPolicies: &identities,
	})
	if !res.Allowed || len(res.Checks) != 1 {
		t.Fatalf("Step Functions PassRole = %+v", res)
	}

	// EventBridge PutTargets: multiple targets, one role denied.
	identities = allowPassRoleDocs(t, []string{role1}, "events.amazonaws.com")
	res = authorizer.Check(context.Background(), PassRoleInput{
		Request: Request{
			Service: "events", Action: "PutTargets", Region: "us-east-1", AccountID: "123456789012",
			Params: map[string]any{
				"Rule": "nightly",
				"Targets": []any{
					map[string]any{"Id": "1", "Arn": "arn:aws:lambda:us-east-1:123456789012:function:fn", "RoleArn": role1},
					map[string]any{"Id": "2", "Arn": "arn:aws:lambda:us-east-1:123456789012:function:fn2", "RoleArn": role2},
				},
			},
		},
		Principal: principal, IdentityPolicies: &identities,
	})
	if res.Allowed || len(res.Denied) != 1 || len(res.Checks) != 2 {
		t.Fatalf("EventBridge PutTargets PassRole = %+v", res)
	}

	// EventBridge PutRule.
	identities = allowPassRoleDocs(t, []string{role1}, "events.amazonaws.com")
	res = authorizer.Check(context.Background(), PassRoleInput{
		Request: Request{
			Service: "events", Action: "PutRule", Region: "us-east-1", AccountID: "123456789012",
			Params: map[string]any{"Name": "nightly", "RoleArn": role1},
		},
		Principal: principal, IdentityPolicies: &identities,
	})
	if !res.Allowed {
		t.Fatalf("EventBridge PutRule PassRole = %+v", res)
	}

	// EC2 CreateFlowLogs direct role ARN member.
	identities = allowPassRoleDocs(t, []string{role1}, "vpc-flow-logs.amazonaws.com")
	res = authorizer.Check(context.Background(), PassRoleInput{
		Request: Request{
			Service: "ec2", Action: "CreateFlowLogs", Region: "us-east-1", AccountID: "123456789012",
			Params: map[string]any{"DeliverLogsPermissionArn": role1},
		},
		Principal: principal, IdentityPolicies: &identities,
	})
	if !res.Allowed {
		t.Fatalf("EC2 CreateFlowLogs PassRole = %+v", res)
	}
}

type sessionTestSource struct {
	identity policy.IdentityPolicies
	opts     policy.CollectionOptions
}

func (s *sessionTestSource) CollectIdentityPoliciesWithOptions(_ context.Context, _, _ string, opts policy.CollectionOptions) (policy.IdentityPolicies, error) {
	s.opts = opts
	out := s.identity
	for _, in := range opts.Session {
		p, err := policy.ParsePolicy(in.Document, in.Identity)
		if err != nil {
			out.ParseErrors = append(out.ParseErrors, err.Error())
			continue
		}
		out.Session = append(out.Session, p)
	}
	return out, nil
}

func TestPassRoleSessionPolicyHandling(t *testing.T) {
	r := testResolver(t)
	roleARN := "arn:aws:iam::123456789012:role/lambda-exec"
	req := Request{
		Service: "lambda", Action: "CreateFunction", Region: "us-east-1", AccountID: "123456789012",
		Params: map[string]any{"FunctionName": "fn", "Role": roleARN},
	}
	identities := allowPassRoleDocs(t, []string{roleARN}, "lambda.amazonaws.com")
	// Session policy allows only s3:GetObject, so implicit deny for PassRole.
	sessionDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`
	source := &sessionTestSource{identity: identities}
	authorizer := NewPassRoleAuthorizer(r)
	authorizer.Policies = source
	res := authorizer.Check(context.Background(), PassRoleInput{
		Request: req,
		Principal: Principal{
			Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice",
			Policy: sessionDoc,
		},
	})
	if res.Allowed {
		t.Fatalf("session policy that does not allow PassRole must deny: %+v", res)
	}
	if len(source.opts.Session) != 1 {
		t.Fatalf("session policy was not passed to collection: %+v", source.opts.Session)
	}
	sessionAllow := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:PassRole","Resource":"*"}]}`
	source = &sessionTestSource{identity: identities}
	authorizer.Policies = source
	res = authorizer.Check(context.Background(), PassRoleInput{
		Request: req,
		Principal: Principal{
			Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice",
			Policy: sessionAllow,
		},
	})
	if !res.Allowed {
		t.Fatalf("session policy allowing PassRole should allow: %+v", res)
	}
}

type capturePolicySource struct {
	principal string
	opts      policy.CollectionOptions
	identity  policy.IdentityPolicies
}

func (c *capturePolicySource) CollectIdentityPoliciesWithOptions(_ context.Context, _, principal string, opts policy.CollectionOptions) (policy.IdentityPolicies, error) {
	c.principal = principal
	c.opts = opts
	out := c.identity
	for _, in := range opts.Session {
		p, err := policy.ParsePolicy(in.Document, in.Identity)
		if err != nil {
			out.ParseErrors = append(out.ParseErrors, err.Error())
			continue
		}
		out.Session = append(out.Session, p)
	}
	return out, nil
}

func TestPassRoleNilMappingAndBareRolePath(t *testing.T) {
	r := testResolver(t)
	principal := Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"}
	roleARN := "arn:aws:iam::123456789012:role/team/lambda-exec"
	req := Request{
		Service: "lambda", Action: "CreateFunction", Region: "us-east-1", AccountID: "123456789012",
		Params: map[string]any{"FunctionName": "fn", "Role": "team/lambda-exec"},
	}
	identities := allowPassRoleDocs(t, []string{roleARN}, "lambda.amazonaws.com")
	authorizer := NewPassRoleAuthorizer(r)
	// Resolution with nil Mapping must not panic and still checks the bare path role.
	res := r.Resolve(req)
	res.Mapping = nil
	decision := authorizer.Check(context.Background(), PassRoleInput{
		Request: req, Principal: principal, Resolution: &res, IdentityPolicies: &identities,
	})
	if !decision.Allowed || len(decision.Checks) != 1 || decision.Checks[0].Resource != roleARN {
		t.Fatalf("bare path/nil mapping PassRole = %+v", decision)
	}
}

func TestPassRoleAssumedRoleAndFederatedIdentityCollection(t *testing.T) {
	r := testResolver(t)
	roleARN := "arn:aws:iam::123456789012:role/caller-role"
	targetRoleARN := "arn:aws:iam::123456789012:role/lambda-exec"
	req := Request{
		Service: "lambda", Action: "CreateFunction", Region: "us-east-1", AccountID: "123456789012",
		Params: map[string]any{"FunctionName": "fn", "Role": targetRoleARN},
	}
	identities := allowPassRoleDocs(t, []string{targetRoleARN}, "lambda.amazonaws.com")

	// Assumed-role principal uses the underlying RoleARN, not the session ARN.
	source := &capturePolicySource{identity: identities}
	authorizer := NewPassRoleAuthorizer(r)
	authorizer.Policies = source
	decision := authorizer.Check(context.Background(), PassRoleInput{
		Request: req,
		Principal: Principal{
			Kind: PrincipalAssumedRole, AccountID: "123456789012",
			ARN:     "arn:aws:sts::123456789012:assumed-role/caller-role/session",
			RoleARN: roleARN, RoleSessionName: "session",
		},
	})
	if !decision.Allowed {
		t.Fatalf("assumed-role PassRole denied: %+v", decision)
	}
	if source.principal != roleARN {
		t.Fatalf("policy collection principal = %q, want role ARN %q", source.principal, roleARN)
	}

	// Federated user has no IAM entity policies; session policy alone applies.
	sessionAllow := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:PassRole","Resource":"*"}]}`
	source = &capturePolicySource{identity: policy.IdentityPolicies{}}
	authorizer.Policies = source
	decision = authorizer.Check(context.Background(), PassRoleInput{
		Request: req,
		Principal: Principal{
			Kind: PrincipalFederatedUser, AccountID: "123456789012",
			ARN: "arn:aws:sts::123456789012:federated-user/bob", Policy: sessionAllow,
		},
	})
	if !decision.Allowed || len(decision.Checks) != 1 {
		t.Fatalf("federated user session-policy PassRole = %+v", decision)
	}
	if source.principal != "" {
		t.Fatalf("federated user should not query IAM entity policies, got principal %q", source.principal)
	}
}
