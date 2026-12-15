package auth

import (
	"testing"
	"time"

	"jaiscloud/internal/aws/authz"
)

func TestPrincipalFromCredential(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cred := &Credential{
		Kind:                PrincipalAssumedRole,
		AccountID:           "123456789012",
		ARN:                 "arn:aws:sts::123456789012:assumed-role/app/session",
		RoleName:            "app",
		RoleSessionName:     "session",
		RoleARN:             "arn:aws:iam::123456789012:role/app",
		Policy:              `{"Version":"2012-10-17","Statement":[]}`,
		PolicyArns:          []string{"arn:aws:iam::123456789012:policy/p"},
		PermissionsBoundary: "arn:aws:iam::123456789012:policy/b",
		Tags:                map[string]string{"env": "prod"},
		MFAPresent:          true,
		MFAAuthenticatedAt:  now,
	}
	p := PrincipalFromCredential(cred)
	if p.Kind != authz.PrincipalAssumedRole || p.ARN != cred.ARN || p.AccountID != "123456789012" ||
		p.Tags["env"] != "prod" || p.Policy != cred.Policy || len(p.PolicyArns) != 1 ||
		p.PermissionsBoundary != cred.PermissionsBoundary || !p.MFAKnown || !p.MFAPresent ||
		!p.MFAAuthenticatedAt.Equal(now) {
		t.Fatalf("PrincipalFromCredential = %+v", p)
	}
	if got := cred.AuthzPrincipal(); got.Kind != authz.PrincipalAssumedRole {
		t.Fatalf("Credential.AuthzPrincipal kind = %v", got.Kind)
	}
	for _, tc := range []struct {
		kind PrincipalKind
		want authz.PrincipalKind
	}{
		{PrincipalRoot, authz.PrincipalRoot},
		{PrincipalIAMUser, authz.PrincipalUser},
		{PrincipalFederatedUser, authz.PrincipalFederatedUser},
	} {
		if got := PrincipalFromCredential(&Credential{Kind: tc.kind}).Kind; got != tc.want {
			t.Errorf("kind %s -> %s want %s", tc.kind, got, tc.want)
		}
	}
	ctx, err := authz.BuildConditionContext(authz.Request{Service: "s3", Action: "GetObject"}, authz.ConditionOptions{
		Principal: PrincipalFromCredential(&Credential{
			Kind: PrincipalIAMUser, AccountID: "123456789012",
			ARN: "arn:aws:iam::123456789012:user/alice", UserName: "alice",
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if cv, ok := ctx.Get("aws:PrincipalArn"); !ok || cv.Values[0] != "arn:aws:iam::123456789012:user/alice" {
		t.Fatalf("condition principal arn = %+v, %v", cv, ok)
	}
	if cv, ok := ctx.Get("aws:username"); !ok || cv.Values[0] != "alice" {
		t.Fatalf("condition username = %+v, %v", cv, ok)
	}
}
