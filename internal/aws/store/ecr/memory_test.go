package ecr

import (
	"context"
	"strings"
	"testing"
)

func TestRestoreLegacyRegistryPolicyScope(t *testing.T) {
	ctx := context.Background()
	legacy := `{"repos":{},"ptc_rules":{},"registry_policy":"legacy-policy"}`
	const policy = "legacy-policy"

	// Explicit restore scope preserves a legacy policy for non-default
	// account/region (the ECR provider passes the blob's account/region).
	s := NewMemoryECRStore()
	if err := s.RestoreWithScope(ctx, strings.NewReader(legacy), "222222222222", "us-west-2"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.GetRegistryPolicyFor("222222222222", "us-west-2"); err != nil || got != policy {
		t.Fatalf("scoped legacy policy = %q, %v", got, err)
	}
	if _, err := s.GetRegistryPolicyFor(defaultRegistryAccount, defaultRegistryRegion); err == nil {
		t.Fatal("legacy policy leaked to default account/region")
	}

	// Without a restore scope, a single repository's account/region is
	// recovered from the snapshot.
	inferred := `{"repos":{"222222222222:repo":{"Name":"repo","RegistryID":"222222222222","ARN":"arn:aws:ecr:eu-west-1:222222222222:repository/repo"}},"ptc_rules":{},"registry_policy":"legacy-policy"}`
	s2 := NewMemoryECRStore()
	if err := s2.Restore(ctx, strings.NewReader(inferred)); err != nil {
		t.Fatal(err)
	}
	if got, err := s2.GetRegistryPolicyFor("222222222222", "eu-west-1"); err != nil || got != policy {
		t.Fatalf("inferred legacy policy = %q, %v", got, err)
	}

	// With neither scope nor a unique account/region in repos, the documented
	// default fallback keeps the policy instead of silently dropping it.
	s3 := NewMemoryECRStore()
	if err := s3.Restore(ctx, strings.NewReader(legacy)); err != nil {
		t.Fatal(err)
	}
	if got, err := s3.GetRegistryPolicyFor(defaultRegistryAccount, defaultRegistryRegion); err != nil || got != policy {
		t.Fatalf("fallback legacy policy = %q, %v", got, err)
	}
}
