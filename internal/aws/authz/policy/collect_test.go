package policy

import (
	"context"
	"strings"
	"testing"
)

type fakeSource struct {
	inline   map[string][]NamedPolicyDocument
	attached map[string][]string
	groups   map[string][]GroupInfo
	managed  map[string]string
	boundary map[string]string
}

func (f *fakeSource) ListInlinePolicies(_ context.Context, ownerType, ownerName string) ([]NamedPolicyDocument, error) {
	return f.inline[ownerType+"/"+ownerName], nil
}

func (f *fakeSource) ListAttachedPolicies(_ context.Context, ownerType, ownerARN string) ([]string, error) {
	return f.attached[ownerType+"/"+ownerARN], nil
}

func (f *fakeSource) ListGroupsForUser(_ context.Context, userName string) ([]GroupInfo, error) {
	return f.groups[userName], nil
}

func (f *fakeSource) ManagedPolicyDocument(_ context.Context, policyARN string) (string, bool, error) {
	doc, ok := f.managed[policyARN]
	return doc, ok, nil
}

func (f *fakeSource) PermissionsBoundaryARN(_ context.Context, principal PrincipalRef) (string, error) {
	return f.boundary[principal.ARN], nil
}

func TestCollectIdentityPoliciesUserGroupsBoundarySession(t *testing.T) {
	allowRead := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`
	allowList := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*"}]}`
	boundaryDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`
	sessionDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`
	userARN := "arn:aws:iam::123456789012:user/alice"
	groupARN := "arn:aws:iam::123456789012:group/devs"
	managedARN := "arn:aws:iam::123456789012:policy/read"

	src := &fakeSource{
		inline: map[string][]NamedPolicyDocument{
			"user/alice": {{Name: "user-inline", Document: allowRead}},
			"group/devs": {{Name: "group-inline", Document: allowList}},
		},
		attached: map[string][]string{
			"user/" + userARN:   {managedARN},
			"group/" + groupARN: {managedARN},
		},
		groups: map[string][]GroupInfo{
			"alice": {{Name: "devs", ARN: groupARN}},
		},
		managed: map[string]string{
			managedARN: allowRead,
			"arn:aws:iam::123456789012:policy/boundary": boundaryDoc,
		},
		boundary: map[string]string{
			userARN: "arn:aws:iam::123456789012:policy/boundary",
		},
	}
	ref, ok := ParsePrincipalARN(userARN)
	if !ok || ref.Kind != PrincipalRefUser || ref.Name != "alice" {
		t.Fatalf("ParsePrincipalARN = %+v, %v", ref, ok)
	}
	opts := CollectionOptions{
		Session: []PolicyDocumentInput{{Identity: PolicyIdentity{Kind: PolicyKindSession, Name: "session"}, Document: sessionDoc}},
	}
	collected, err := CollectIdentityPolicies(context.Background(), src, ref, opts)
	if err != nil {
		t.Fatal(err)
	}
	if len(collected.ParseErrors) != 0 {
		t.Fatalf("ParseErrors = %v", collected.ParseErrors)
	}
	if len(collected.Identity) != 4 {
		t.Fatalf("expected 4 identity policies, got %d: %+v", len(collected.Identity), collected.Identity)
	}
	hasUserInline := false
	hasGroupInline := false
	for _, p := range collected.Identity {
		if p.Identity.Kind == PolicyKindInline && p.Identity.OwnerType == "user" && p.Identity.OwnerName == "alice" && p.Identity.Name == "user-inline" {
			hasUserInline = true
		}
		if p.Identity.Kind == PolicyKindInline && p.Identity.OwnerType == "group" && p.Identity.OwnerName == "devs" && p.Identity.Name == "group-inline" {
			hasGroupInline = true
		}
	}
	if !hasUserInline || !hasGroupInline {
		t.Fatalf("missing inline identities: %+v", collected.Identity)
	}
	if len(collected.PermissionsBoundary) != 1 || collected.PermissionsBoundary[0].Identity.ARN != "arn:aws:iam::123456789012:policy/boundary" {
		t.Fatalf("boundary = %+v", collected.PermissionsBoundary)
	}
	if len(collected.Session) != 1 {
		t.Fatalf("session = %+v", collected.Session)
	}
}

func TestCollectIdentityPoliciesBoundaryOverrideAndMalformed(t *testing.T) {
	allowAll := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`
	src := &fakeSource{
		managed: map[string]string{"arn:aws:iam::123:policy/p": allowAll},
	}
	ref := PrincipalRef{Kind: PrincipalRefRole, Name: "app", ARN: "arn:aws:iam::123:role/app"}
	collected, err := CollectIdentityPolicies(context.Background(), src, ref, CollectionOptions{
		Additional: []PolicyDocumentInput{{Document: allowAll}},
		PermissionsBoundaryOverride: []PolicyDocumentInput{
			{Identity: PolicyIdentity{Kind: PolicyKindPermissionsBoundary, ARN: "arn:aws:iam::123:policy/override"}, Document: allowAll},
		},
		Session: []PolicyDocumentInput{{Document: "{bad"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(collected.Identity) != 1 {
		t.Fatalf("identity = %+v", collected.Identity)
	}
	if len(collected.PermissionsBoundary) != 1 || collected.PermissionsBoundary[0].Identity.ARN != "arn:aws:iam::123:policy/override" {
		t.Fatalf("boundary = %+v", collected.PermissionsBoundary)
	}
	if len(collected.ParseErrors) != 1 || !strings.Contains(collected.ParseErrors[0], "session") {
		t.Fatalf("ParseErrors = %v", collected.ParseErrors)
	}
}

func TestParsePrincipalARNPaths(t *testing.T) {
	ref, ok := ParsePrincipalARN("arn:aws:iam::123456789012:role/team/deploy")
	if !ok || ref.Kind != PrincipalRefRole || ref.Name != "deploy" || ref.ARN != "arn:aws:iam::123456789012:role/team/deploy" {
		t.Fatalf("ref = %+v ok=%v", ref, ok)
	}
	if _, ok := ParsePrincipalARN("arn:aws:iam::123456789012:policy/x"); ok {
		t.Fatal("policy ARN must not parse as principal")
	}
	if _, ok := ParsePrincipalARN("not-an-arn"); ok {
		t.Fatal("invalid ARN must not parse")
	}
	if got := PolicyNameFromARN("arn:aws:iam::123:policy/team/read"); got != "read" {
		t.Fatalf("PolicyNameFromARN = %q", got)
	}
}
