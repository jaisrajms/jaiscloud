package ecr

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
	ecrstore "jaiscloud/internal/aws/store/ecr"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

func ecrPolicyNR(account, region string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "ecr",
		AccountID: account,
		Region:    region,
		Params:    params,
		ResourceID: func(_, name string) string {
			return "arn:aws:ecr:" + region + ":" + account + ":repository/" + name
		},
	}
}

func callECRPolicy(t *testing.T, routes map[string]provider.HandlerFunc, account, region, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["ECR."+action](context.Background(), ecrPolicyNR(account, region, params))
	if err != nil {
		t.Fatalf("ECR.%s: %v", action, err)
	}
	return resp.Data
}

func TestECRRepositoryAndRegistryPolicyLookups(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := New(ecrstore.NewMemoryECRStore()).WithResourceStore(rs)
	routes := p.Routes()

	const (
		account = "000000000000"
		region  = "us-east-1"
		repo    = "team/app"
	)
	callECRPolicy(t, routes, account, region, "CreateRepository", map[string]any{"repositoryName": repo})
	repoARN := "arn:aws:ecr:" + region + ":" + account + ":repository/" + repo
	repoPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"ecr:GetRepositoryPolicy","Resource":"` + repoARN + `"}]}`
	callECRPolicy(t, routes, account, region, "SetRepositoryPolicy", map[string]any{
		"repositoryName": repo, "policyText": repoPolicy,
	})

	pols, err := p.PoliciesFor(ctx, policy.Request{Action: "ecr:GetRepositoryPolicy", Resource: repoARN})
	if err != nil || len(pols) != 1 || pols[0].Raw != repoPolicy {
		t.Fatalf("repository policy = %+v, err=%v", pols, err)
	}
	// Malformed write is rejected and preserves the stored policy.
	if _, err := routes["ECR.SetRepositoryPolicy"](ctx, ecrPolicyNR(account, region, map[string]any{
		"repositoryName": repo, "policyText": "{broken",
	})); err == nil {
		t.Fatal("malformed repository policy accepted")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "InvalidParameterException" || pe.HTTPStatus != 400 {
		t.Fatalf("malformed repository policy error = %v", err)
	}
	pols, err = p.PoliciesFor(ctx, policy.Request{Action: "ecr:GetRepositoryPolicy", Resource: repoARN})
	if err != nil || len(pols) != 1 || pols[0].Raw != repoPolicy {
		t.Fatalf("policy after rejected update = %+v, err=%v", pols, err)
	}

	// Policy updates are visible immediately.
	repoDeny := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"ecr:GetRepositoryPolicy","Resource":"` + repoARN + `"}]}`
	callECRPolicy(t, routes, account, region, "SetRepositoryPolicy", map[string]any{
		"repositoryName": repo, "policyText": repoDeny,
	})
	pols, err = p.PoliciesFor(ctx, policy.Request{Action: "ecr:GetRepositoryPolicy", Resource: repoARN})
	if err != nil || len(pols) != 1 || pols[0].Document.Statement[0].Effect != policy.EffectDeny {
		t.Fatalf("updated repository policy = %+v, err=%v", pols, err)
	}
	// Deletion is visible immediately.
	callECRPolicy(t, routes, account, region, "DeleteRepositoryPolicy", map[string]any{"repositoryName": repo})
	pols, err = p.PoliciesFor(ctx, policy.Request{Action: "ecr:GetRepositoryPolicy", Resource: repoARN})
	if err != nil || len(pols) != 0 {
		t.Fatalf("deleted repository policy = %+v, err=%v", pols, err)
	}

	// Registry policy is returned for the registry's repository ARNs and is
	// scoped to the ARN's account and region.
	registryPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"ecr:GetRepositoryPolicy","Resource":"arn:aws:ecr:` + region + `:` + account + `:repository/*"}]}`
	callECRPolicy(t, routes, account, region, "PutRegistryPolicy", map[string]any{"policyText": registryPolicy})
	pols, err = p.PoliciesFor(ctx, policy.Request{Action: "ecr:GetRepositoryPolicy", Resource: repoARN})
	if err != nil || len(pols) != 1 || pols[0].Raw != registryPolicy {
		t.Fatalf("registry policy = %+v, err=%v", pols, err)
	}
	if got := callECRPolicy(t, routes, account, region, "GetRegistryPolicy", map[string]any{}); got["policyText"] != registryPolicy {
		t.Fatalf("GetRegistryPolicy = %#v", got)
	}
	otherRegionARN := "arn:aws:ecr:us-west-2:" + account + ":repository/" + repo
	if pols, err := p.PoliciesFor(ctx, policy.Request{Action: "ecr:GetRepositoryPolicy", Resource: otherRegionARN}); err != nil || len(pols) != 0 {
		t.Fatalf("other-region registry policy = %+v, err=%v", pols, err)
	}
	otherAccountARN := "arn:aws:ecr:" + region + ":333333333333:repository/" + repo
	if pols, err := p.PoliciesFor(ctx, policy.Request{Action: "ecr:GetRepositoryPolicy", Resource: otherAccountARN}); err != nil || len(pols) != 0 {
		t.Fatalf("other-account registry policy = %+v, err=%v", pols, err)
	}
	if _, err := routes["ECR.PutRegistryPolicy"](ctx, ecrPolicyNR(account, region, map[string]any{"policyText": "not-json"})); err == nil {
		t.Fatal("malformed registry policy accepted")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "InvalidParameterException" {
		t.Fatalf("malformed registry policy error = %v", err)
	}
	// Delete is visible immediately.
	callECRPolicy(t, routes, account, region, "DeleteRegistryPolicy", map[string]any{})
	pols, err = p.PoliciesFor(ctx, policy.Request{Action: "ecr:GetRepositoryPolicy", Resource: repoARN})
	if err != nil || len(pols) != 0 {
		t.Fatalf("deleted registry policy = %+v, err=%v", pols, err)
	}

	// Registry policy persists through the ECR snapshot and is loaded by a
	// fresh provider before any wire request.
	callECRPolicy(t, routes, account, region, "PutRegistryPolicy", map[string]any{"policyText": registryPolicy})
	fresh := New(ecrstore.NewMemoryECRStore()).WithResourceStore(rs)
	pols, err = fresh.PoliciesFor(ctx, policy.Request{Action: "ecr:GetRepositoryPolicy", Resource: repoARN})
	if err != nil || len(pols) != 1 || pols[0].Raw != registryPolicy {
		t.Fatalf("persisted registry policy = %+v, err=%v", pols, err)
	}

	// Malformed stored policies fail closed.
	if err := p.store.PutRepositoryPolicy(account, repo, "{broken"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.PoliciesFor(ctx, policy.Request{Action: "ecr:GetRepositoryPolicy", Resource: repoARN}); err == nil {
		t.Fatal("malformed stored repository policy did not fail closed")
	}
	if err := p.store.PutRepositoryPolicy(account, repo, ""); err != nil {
		t.Fatal(err)
	}
	p.store.PutRegistryPolicyFor(account, region, "{broken")
	if _, err := p.PoliciesFor(ctx, policy.Request{Action: "ecr:GetRepositoryPolicy", Resource: repoARN}); err == nil {
		t.Fatal("malformed stored registry policy did not fail closed")
	}
}

type failingECRStore struct {
	store.ResourceStore
	err error
}

func (s failingECRStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func TestECRPolicyLookupStoreErrorsFailClosed(t *testing.T) {
	rs := failingECRStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store offline")}
	p := New(ecrstore.NewMemoryECRStore()).WithResourceStore(rs)
	repoARN := "arn:aws:ecr:us-east-1:000000000000:repository/team/app"
	if _, err := p.PoliciesFor(context.Background(), policy.Request{Action: "ecr:GetRepositoryPolicy", Resource: repoARN}); err == nil {
		t.Fatal("snapshot store error did not fail closed")
	}
}

func TestECRLegacySnapshotPolicyPreservesNonDefaultAccount(t *testing.T) {
	ctx := context.Background()
	const (
		account = "222222222222"
		region  = "us-west-2"
		repoARN = "arn:aws:ecr:us-west-2:222222222222:repository/team/app"
	)
	registryPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"333333333333"},"Action":"ecr:GetRepositoryPolicy","Resource":"arn:aws:ecr:us-west-2:222222222222:repository/*"}]}`
	legacySnapshot := fmt.Sprintf(`{"repos":{},"ptc_rules":{},"registry_policy":%q}`, registryPolicy)
	rs := store.NewMemoryResourceStore()
	if err := rs.Upsert(ctx, account, store.GlobalRegion, store.ResourceEntry{
		Type: rtECRState, ID: "state", Data: []byte(legacySnapshot),
	}); err != nil {
		t.Fatal(err)
	}
	p := New(ecrstore.NewMemoryECRStore()).WithResourceStore(rs)
	pols, err := p.PoliciesFor(ctx, policy.Request{Action: "ecr:GetRepositoryPolicy", Resource: repoARN})
	if err != nil || len(pols) != 1 || pols[0].Raw != registryPolicy {
		t.Fatalf("legacy non-default account registry policy = %+v, err=%v", pols, err)
	}
}
