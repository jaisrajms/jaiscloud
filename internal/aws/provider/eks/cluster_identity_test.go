package eks

import (
	"context"
	"encoding/json"
	"regexp"
	"testing"
	"time"

	"jaiscloud/internal/store"
)

func TestClusterIdentityAndFields(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	p := New(res)

	createResp, err := p.CreateCluster(ctx, eksTestNR("CreateCluster", map[string]any{
		"name":    "prod",
		"roleArn": "arn:aws:iam::123456789012:role/eks",
		"version": "1.31",
		"tags":    map[string]any{"env": "prod"},
		"resourcesVpcConfig": map[string]any{
			"subnetIds":        []any{"subnet-aaaa", "subnet-bbbb"},
			"securityGroupIds": []any{"sg-1234"},
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	cluster := createResp.Data["cluster"].(map[string]any)
	assertClusterIdentity(t, cluster)
	if cluster["endpoint"] == "" || cluster["version"] != "1.31" ||
		cluster["platformVersion"] == "" || cluster["certificateAuthority"] == nil ||
		cluster["resourcesVpcConfig"] == nil {
		t.Fatalf("cluster is missing required fields: %#v", cluster)
	}

	descResp, err := p.DescribeCluster(ctx, eksTestNR("DescribeCluster", map[string]any{"name": "prod"}))
	if err != nil {
		t.Fatal(err)
	}
	desc := descResp.Data["cluster"].(map[string]any)
	assertClusterIdentity(t, desc)
	if issuer(desc) != issuer(cluster) {
		t.Fatalf("issuer changed between create and describe: %q vs %q", issuer(cluster), issuer(desc))
	}

	// A fresh provider over the same store must return the same issuer.
	restarted := New(res)
	againResp, err := restarted.DescribeCluster(ctx, eksTestNR("DescribeCluster", map[string]any{"name": "prod"}))
	if err != nil {
		t.Fatal(err)
	}
	again := againResp.Data["cluster"].(map[string]any)
	if issuer(again) != issuer(cluster) {
		t.Fatalf("issuer changed across restart: %q vs %q", issuer(cluster), issuer(again))
	}
}

func TestLegacyClusterGetsStableIssuer(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	legacy, _ := json.Marshal(eksCluster{
		Name:      "legacy",
		Status:    "ACTIVE",
		Arn:       "arn:aws:eks:us-east-1:123456789012:cluster/legacy",
		CreatedAt: time.Now(),
	})
	if err := res.Create(ctx, "123456789012", "us-east-1", store.ResourceEntry{
		Type: rtCluster, ID: "legacy", Data: legacy,
	}); err != nil {
		t.Fatal(err)
	}

	p := New(res)
	firstResp, err := p.DescribeCluster(ctx, eksTestNR("DescribeCluster", map[string]any{"name": "legacy"}))
	if err != nil {
		t.Fatal(err)
	}
	first := firstResp.Data["cluster"].(map[string]any)
	assertClusterIdentity(t, first)

	secondResp, err := New(res).DescribeCluster(ctx, eksTestNR("DescribeCluster", map[string]any{"name": "legacy"}))
	if err != nil {
		t.Fatal(err)
	}
	second := secondResp.Data["cluster"].(map[string]any)
	if issuer(first) != issuer(second) {
		t.Fatalf("backfilled issuer changed: %q vs %q", issuer(first), issuer(second))
	}
}

func assertClusterIdentity(t *testing.T, cluster map[string]any) {
	t.Helper()
	iss := issuer(cluster)
	if !regexp.MustCompile(`^https://oidc\.eks\.us-east-1\.amazonaws\.com/id/[0-9a-f]{32}$`).MatchString(iss) {
		t.Fatalf("unexpected OIDC issuer %q (cluster=%#v)", iss, cluster)
	}
	if cluster["status"] != "ACTIVE" {
		t.Fatalf("status = %v", cluster["status"])
	}
}

func issuer(cluster map[string]any) string {
	identity, _ := cluster["identity"].(map[string]any)
	oidc, _ := identity["oidc"].(map[string]any)
	s, _ := oidc["issuer"].(string)
	return s
}
